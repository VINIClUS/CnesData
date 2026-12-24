# Fluxo de billing

O que é: como a plataforma reserva e acerta a cota de uma run, recebe eventos da Stripe e corta o
acesso de uma conta. Leia antes de mexer em cota, assinatura ou revogação, ou ao mudar
`BILLING_MODE`. A operação do dia a dia está no
[runbook de reconciliação](../runbooks/billing-reconciliation.md); a execução da run, em
[run-saga.md](run-saga.md).

Tudo aqui vem do código e do IaC. O modo de billing em uso na API de produção não foi verificado.

## Termos

- **Conta de billing**: quem paga. Pode ter vários tenants (municípios).
- **Snapshot de entitlement**: a cópia local do que a assinatura permite. É gravado no DynamoDB, e
  as decisões críticas leem essa cópia, não a Stripe.
- **Companion**: o registro de billing ligado a uma run (`RunBillingState`). Guarda a conta, a
  reserva e o fence de billing.
- **Inbox**: a fila de eventos da Stripe gravada no DynamoDB.

## Modos

Duas variáveis decidem o comportamento (`packages/cnes_infra/src/cnes_infra/billing/settings/settings.py`):
`BILLING_MODE` e `BILLING_ENFORCEMENT_MODE`.

| `BILLING_MODE` | `BILLING_ENFORCEMENT_MODE` | Efeito |
|---|---|---|
| `disabled` (padrão) | qualquer | Sem cota e sem Stripe. O `billing_worker` sai com 0 sem fazer nada |
| `stripe` | `off` (padrão) | Stripe e inbox funcionam. Nada é negado, e a perda de acesso vista na Stripe não corta runs |
| `stripe` | `shadow` | Igual a `off`, mas registra na auditoria o que teria sido negado (agente e tenant novos, leitura de serving) e a perda de acesso |
| `stripe` | `enforce` | Cota, negação e revogação valem de verdade |

`BILLING_MODE=stripe` exige `PROFILE=aws`. Só a última linha produz o modo de execução `STRIPE`, em
que a run precisa de companion e a publicação consome a reserva. A revogação por administrador é
exceção: está ativa em todo modo `stripe` (ver [Revogação](#revogação)).

Segundo o IaC, as tasks do `data_processor` recebem `BILLING_MODE=disabled`
(`infra/opentofu/modules/processing/ecs.tf`).

## Cota de uma run

```mermaid
stateDiagram-v2
    [*] --> reserved: cria a run
    reserved --> reserved: venceu com a run ativa
    reserved --> consumed: publicou ou venceu com a run encerrada
    reserved --> released: revogada, negada ou sem run
    consumed --> [*]
    released --> [*]
```

| Passo | O que acontece | Transação |
|---|---|---|
| Reservar | Confere o snapshot, soma uma run ao período e reserva os bytes de leitura estimados. Cria a run, o companion, a chave de idempotência e o evento | Uma só (`_run_actions`, em `dynamodb_quota.py`) |
| Consumir | Transforma a reserva em consumo, pelo valor reservado | A mesma que troca o pointer e publica (`_publication_billing_actions`) |
| Liberar por publicação negada | Devolve os bytes, e a run vai de `PUBLISHING` a `FAILED`. A run continua contada no período | Uma só (`dynamodb_revocation_publication.py`) |
| Liberar por revogação | Devolve os bytes. A run continua contada no período | Separada do cancelamento das units (`RunCancellation`) |
| Expirar | Depende do estado da run (próxima tabela) | Uma por reserva (`dynamodb_quota_recovery.py`) |

Quem acerta uma reserva vencida é o comando `release-expired-reservations`. A de consulta analítica
ele libera direto. Na de run, vencer não basta para liberar; ele olha a run:

| Situação da run | Resultado |
|---|---|
| Não existe | Libera tudo, inclusive a run contada |
| Encerrada, mesmo em `FAILED` ou `CANCELED` | Consome o valor reservado |
| Ainda ativa | Renova a reserva por 15 minutos |

Hoje, nenhuma rota cria reserva de run: `RunAuthorizationService.authorize_and_create`, o ponto de
entrada, só tem chamadores em testes. O mesmo vale para a cota de consultas analíticas
(`authorize_analytics_query`).

### Capacidade de agentes e tenants

Capacidade é o número de agentes e tenants que o plano permite. Em `enforce`, a API reserva a vaga
por 15 minutos antes de criar o recurso. Nos dois casos, reservar é um passo, e criar o recurso e
consumir a reserva são uma transação só. Se parar entre os dois, sobra uma reserva sem recurso, que
o comando de expiração libera. Antes de liberar, ele procura prova de que o recurso nasceu daquela
reserva; se achar, consome. Com `BILLING_MODE=stripe` em `off` ou `shadow`, a contagem sobe junto
com o recurso, sem limite. Detalhes em
[capacidade](../runbooks/billing-reconciliation.md#capacidade-agentes-e-tenants).

### `ExecutionPermit` não é o semáforo

Antes de iniciar uma wave, `BillingConcurrencyPolicy` devolve um `ExecutionPermit`: o paralelismo
permitido e o fence de billing. Ele não consome cota. O `UnitPermit`, semáforo do ambiente, é outro
mecanismo e não é de billing. Ver [dois permits diferentes](run-saga.md#dois-permits-diferentes).

## Inbox da Stripe

O webhook só confere a assinatura e guarda o evento. Quem aplica é o `billing_worker`.

```mermaid
stateDiagram-v2
    [*] --> pending: evento aceito
    [*] --> ignored: tipo não tratado ou sem customer
    pending --> processing: claim
    processing --> processed: aplicado ou sem mudança
    processing --> failed_retryable: falha temporária
    processing --> processing: lease vencido e novo claim
    failed_retryable --> processing: novo claim
    processing --> failed_final: falha permanente ou limite
    processed --> [*]
    failed_final --> [*]
    ignored --> [*]
```

- **Receber.** A escrita só acontece se o evento não existir; repetição não muda nada. Se o DynamoDB
  falhar, a resposta é 503.
- **Processar.** O claim vale 300 segundos. A espera entre tentativas começa em 30 segundos e dobra
  até uma hora. Depois de 75 tentativas, o evento vai a `failed_final`, com evento de auditoria na
  mesma transação.
- **Aplicar.** O snapshot, o fim do evento e a auditoria são gravados em uma transação
  (`commit_claimed_snapshot`). Só depois vem o corte de acesso. Se ele falhar, o erro vira log. O
  `reconcile` refaz o corte; o `revoke-pending` só retoma se o progresso já tiver sido gravado.

## Revogação

Revogar é cortar o acesso agora. Há dois começos:

- **Administrador**, pela API: grava `ADMIN_REVOKED` no snapshot. Vale em qualquer modo `stripe`.
  A rota aceita o dono da conta ou um administrador de tenant vinculado (`require_billing_owner`).
- **Perda de acesso vista na Stripe**: só corta runs em `enforce`; em `shadow`, só audita.

Nos dois casos, a revogação só alcança runs criadas com reserva de cota, porque é a reserva que
grava o índice de runs da conta.

```mermaid
stateDiagram-v2
    [*] --> fencing
    fencing --> canceling: runs marcadas
    canceling --> finalizing: paradas pedidas
    finalizing --> complete: units e reservas acertadas
    complete --> [*]
```

1. **fencing**: cada run ativa vai a `CANCEL_REQUESTED`, e o fence do companion sobe, em uma
   transação por run. Com isso, commits atrasados são recusados. Uma run em `PUBLISHING` vai a
   `FAILED` já aqui, com a reserva liberada, e fica fora das fases seguintes.
2. **canceling**: pede `StopExecution` das execuções conhecidas. Se o pedido falhar, o erro é
   registrado e a fase segue; a execução pode rodar até o fim sem conseguir gravar.
3. **finalizing**: para as runs em `CANCEL_REQUESTED`, cancela as units em lotes. No último passo,
   libera a reserva e fecha o dispatch antes de cancelar as units restantes e levar a run a
   `CANCELED`.

O progresso fica gravado por conta. A revogação por administrador funciona em qualquer modo
`stripe`. Se o processo cair em `enforce`, `revoke-pending` continua da fase em que parou. Em `off`
ou `shadow` ele não retoma nada: é preciso repetir a chamada da API, que retoma o progresso
incompleto.

Na revogação por administrador, o snapshot e o progresso são gravados em passos separados. Se o
processo cair entre os dois, `revoke-pending` não tem o que retomar, e é preciso repetir a chamada
da API. Se a conta já tiver um progresso antigo em `complete`, nem a repetição corta runs. Isso vem
da leitura do código; não foi reproduzido.

## Comandos do billing_worker

Cada comando faz um ciclo limitado e termina. Segundo o IaC, `infra/` não agenda nenhum deles.

| Comando | O que faz |
|---|---|
| `inbox` | Processa eventos vencidos da inbox |
| `recover` | Processa um lote da inbox. Se o lote não vier cheio e nada ficar pendente, busca uma página de eventos direto na Stripe. O cursor só avança com a página resolvida |
| `reconcile` | Compara o snapshot das contas com a Stripe e corrige. Conta com `ADMIN_REVOKED` só é auditada; conta sem snapshot é pulada |
| `revoke-pending` | Retoma revogações incompletas, só em `enforce`. Em `off` e `shadow`, não retoma nada |
| `release-expired-reservations` | Acerta reservas vencidas de cota e de capacidade |

Todos, exceto `recover`, aceitam `--limit` de 1 a 100 (padrão 100).

| Código de saída | Significado |
|---|---|
| 0 | Ciclo concluído, mesmo com falha em alguma conta, ou billing desligado |
| 1 | Erro de billing que interrompeu o ciclo, ou falha temporária ao ler segredos |
| 2 | Argumento, configuração ou segredo inválido |

O `reconcile` e o `revoke-pending` saem com 0 também quando uma dependência falha ao tratar uma
conta: o comando para antes dela e a repete no próximo ciclo. Falha ao ler o cursor ou a lista de
contas sai com 1. Olhe os contadores no log, não só o código de saída.

## Onde ler no código

| Assunto | Arquivo |
|---|---|
| Modos e composição | `packages/cnes_infra/src/cnes_infra/billing/settings/settings.py`, `billing/wiring/composition.py`, `billing/wiring/enforcement.py` |
| Reserva e expiração | `packages/cnes_infra/src/cnes_infra/billing/quota/dynamodb_quota.py`, `dynamodb_quota_recovery.py` |
| Webhook | `apps/central_api/src/central_api/routes/stripe_webhook.py` |
| Inbox e projeção | `packages/cnes_infra/src/cnes_infra/billing/stripe/webhook_inbox.py`, `projector.py` |
| Revogação | `packages/cnes_domain/src/cnes_domain/billing/revocation/service.py` |
| Comandos | `apps/billing_worker/src/billing_worker/main.py`, `worker.py` |
