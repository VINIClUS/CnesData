# Acoplamento em runtime

Este documento mostra a dependência entre processos que nenhum import revela: quem chama quem,
e quais itens do DynamoDB e prefixos do S3 são compartilhados. Leia antes de mudar o formato de
um item ou arquivo, de separar um serviço ou de investigar por que um processo afeta outro. Para
imports, veja [acoplamento entre componentes](coupling.md). A sequência de uma run está em
[run-saga.md](run-saga.md) e os estados, em [run-states.md](run-states.md).

Tudo aqui vem do código e do IaC (OpenTofu) deste repo. Não descreve o que está implantado na
AWS ou na VPS.

## Quem chama quem

O **agente** é o `dump_agent_go`, instalado no município. A **API** é a `central_api`. O
**processor** é o `data_processor`, que roda em tarefas ECS curtas. O **worker de cobrança** é o
`billing_worker`, um programa de linha de comando.

```mermaid
flowchart LR
    agente[Agente] -->|HTTP| api[API]
    painel[Dashboard] -->|HTTP| api
    painel -->|GET com URL assinada| s3[(S3 de dados)]
    stripe[Stripe] -->|webhook| api
    api -->|HTTP| stripe
    api --> ddb[(DynamoDB)]
    api --> s3
    api -->|StartExecution| sfn[Step Functions]
    sfn -->|runTask.sync| proc[Processor]
    proc -->|próxima wave ou StopExecution| sfn
    proc --> ddb
    proc --> s3
    proc -->|auditoria| audit[(S3 de auditoria)]
    agenda[EventBridge Scheduler] -->|runTask| proc
    cobranca[Worker de cobrança] --> ddb
    cobranca -->|HTTP| stripe
    cobranca -->|StopExecution| sfn
    api -->|StopExecution| sfn
```

"Espera" indica se quem chama fica parado até o trabalho terminar.

| Chamada | Mecanismo | Espera? | Onde está |
|---|---|---|---|
| Agente pede job, renova o lease e entrega o manifesto | HTTP; o agente consulta em laço | sim, pela resposta HTTP | `apps/dump_agent_go/internal/rawclient/client.go` |
| Agente envia o arquivo | `PUT` na API, que grava no S3; não há upload direto | sim | `internal/upload/put.go`; `routes/raw_jobs.py` |
| Dashboard lê o resumo | API devolve URL assinada; o navegador baixa do S3 | sim | `useServingOverview.ts`; `serving/aws_signed.py` |
| API inicia o processamento | `StartExecution`, dentro da entrega do manifesto | só pelo início | `RunPlanningService.on_raw_manifest_accepted` |
| Step Functions roda uma tarefa por unit | `ecs:runTask.sync` | sim | `infra/opentofu/modules/processing/state_machine.asl.json` |
| Processor inicia a próxima wave | `StartExecution` na recuperação periódica | só pelo início | `PipelineCoordinator.recover` em `orchestration/coordinator.py` |
| Scheduler roda recuperação e auditoria | `runTask` periódico, se a task definition foi informada | não | `infra/opentofu/modules/schedulers/main.tf` |
| Revogação para execuções | `StopExecution`, pela rota admin ou pelo worker | só pelo pedido | `ImmediateRevocationService`; o worker só com enforce (ver abaixo) |
| API ou processor desfaz um início que não conseguiu registrar | `StopExecution` | só pelo pedido | `compensate_failed_start`, chamada por `run_planning.py` e `coordinator_dispatch_start.py` |
| Stripe avisa a API | webhook; a API só guarda o evento | não | `routes/stripe_webhook.py` |
| API consulta o emissor OIDC ao criar e decidir pedido de acesso | HTTP no `userinfo`, sem repetição | sim, até 3 s | `cnes_infra/auth/userinfo.py` |
| API e worker consultam a Stripe | HTTP | sim | `cnes_infra/billing/stripe/stripe_gateway.py` |

Seis comportamentos que não são óbvios:

- **Gravar a unit não inicia a próxima wave.** Ela só começa quando a recuperação encontra a
  execução anterior terminada. Isso porque `after_persist` (em `aws_composition.py`) roda dentro da
  tarefa `runTask.sync`: a execução ainda está `RUNNING`, e `_settle_started` devolve o dispatch
  atual sem iniciar outro. O que `after_persist` faz é publicar o dataset, falhar o run ou finalizar
  um cancelamento pedido. Exceção, fora da política de produção: um dispatch sem `start_claim` e
  com lease vencido deixa de contar como ativo (`get_active_run_dispatch`), e aí `after_persist`
  pode iniciar outra wave, se nenhuma unit da run tiver lease vivo.
- **A falha ao iniciar não volta para o agente.** `_launch_accepted` registra o erro e segue; o
  manifesto continua aceito. A recuperação do processor retoma runs em `PROCESSING`,
  `PUBLISHING` e `CANCEL_REQUESTED`, mas não em `WAITING_INPUTS`. Um run que falhe ainda nesse
  estado espera um manifesto novo de qualquer uma das suas dependências.
- **O nome da execução é o `dispatch_id`.** Repetir o início com a mesma entrada devolve a
  execução existente. Mudar o cálculo desse ID ou o JSON de entrada muda a proteção.
- **O cancelamento comum não chama a AWS.** `RunPlanningService` e o coordinator cancelam sem
  informar a execução, e `StepFunctionsExecutor.cancel` não faz nada nesse caso. Param a execução
  de fato a revogação e a compensação de um início que não pôde ser registrado.
- **A API não processa evento da Stripe.** Só o worker lê a fila de eventos e aplica o
  resultado.
- **Não achei agendamento do worker de cobrança neste repo.** O `CLAUDE.md` do app diz a
  cadência desejada e deixa o agendamento para o IaC, que não o define aqui.

## Itens compartilhados no DynamoDB

API, processor e worker de cobrança usam a mesma tabela. A maior parte das chaves é montada em
`cnes_infra/control_plane/dynamodb_keys.py` e `cnes_infra/billing/core/keys.py`. Há exceções, como:

- `ENV#`, em `dynamodb_environment_gate.py` (expressões em `dynamodb_gate_updates.py`) e `dynamodb_promotion_snapshot.py`;
- refresh token, em `auth/dynamodb_refresh_codec.py`;
- lead, em `public_leads/dynamodb.py`;
- cursor da outbox, em `dynamodb_outbox_cursor.py`.

A tabela abaixo só lista acesso com caminho de código a partir de uma rota ou de um comando.
Tenant, membership, agente e o cursor da outbox ficaram fora dela.

Ressalva importante: **nenhuma rota ou comando deste repo cria um run**.
`RunAuthorizationService.authorize_and_create` é montado na API, mas ninguém o chama. As linhas
de run, unit, dispatch, publicação e cota descrevem o que o código faz com um run que já
exista.

Leitor e escritor são a API (A), o processor (P) e o worker de cobrança (W).

| Item (partição / ordenação) | Escreve | Lê |
|---|---|---|
| Run: `TENANT#t` / `RUN#r` | A manifesto; P recuperação e unit; A e W revogação | A, P, W |
| Unit: `TENANT#t#RUN#r` / `UNIT#u` | A cria; P executa e cancela ao finalizar um cancelamento; A e W cancelam na revogação | A, P, W |
| Dispatch: mesma partição / `DISPATCH#ACTIVE` | A, P; A e W encerram na revogação | A, P, W |
| Marcador de dependência: `RUN_DEP#` no índice `gsi3` | nenhum caminho vivo; é gravado com o run, na criação ou na passagem de `PLANNED` para `WAITING_INPUTS` | A |
| Outbox: `TENANT#_GLOBAL` / `OUTBOX#e` | A, P, W | P entrega; os escritores releem para reconhecer repetição |
| Manifesto raw: `TENANT#t#RAW#...` e `RAW_MANIFEST#m` | A | A |
| Versão e ponteiro: `VERSION#...`, `POINTER#...` | P | A (serving, competências e execuções), P |
| Job do agente: `TENANT#t` / `JOB#j` | A | A |
| Certificado e refresh token | A | A |
| Idempotência: `IDEMPOTENCY#` | A | A; W, ao tratar capacidade vencida |
| Lead público: `PUBLIC_LEADS` | A | nenhum leitor encontrado |
| Semáforo e contador: `ENV#e#SEMAPHORE`, `ENV#e#ATTEMPTS` | A, P, com política de produção | A, P |
| Fence de promoção: `ENV#e#FENCE` | nenhum chamador neste repo | A, P, com política de produção |

**Outbox** é a fila de eventos gravada na mesma transação da mudança que a originou. O
**fence** é a trava que impede novas execuções durante uma promoção.

`/competences` e `/runs` leem todos os `RUN#` e `VERSION#` do tenant (um dataset só, no caso das
versões de `/competences`) a cada chamada, e esses itens não expiram. Se o volume crescer, a saída
é um índice por tenant e data de criação, com leitura limitada à página; não existe hoje.

Itens de cobrança, cujo fluxo está em [billing-flow.md](billing-flow.md). Eles dependem de
`BILLING_MODE=stripe`, exceto `RUN_BILLING`, que a criação de run sem medição também grava. Abaixo,
"com enforce" quer dizer `BILLING_MODE=stripe` e `BILLING_ENFORCEMENT_MODE=enforce`
(`BillingSettings.execution_mode`):

| Item | Escreve | Lê |
|---|---|---|
| Cobrança do run: `RUN_BILLING#r` | A e P vinculam a execução; A e W revogam | A, P, W |
| Direito de uso: `ENTITLEMENT` | W, a partir da Stripe; A na revogação admin | A, W; P na publicação, com enforce |
| Conta, vínculo com tenant e customer | A | A, W |
| Plano e preço | nenhum chamador de `publish_plan` | A no checkout; W |
| Uso e reservas de cota do período | P consome na publicação, com enforce; A e W liberam na revogação; W trata as vencidas | A, P, W |
| Capacidade de tenants e agentes | A reserva, consome e libera; W trata as vencidas | A, W |
| Evento da Stripe: `STRIPE_EVENT#e` | A guarda; W processa e importa | W |
| Progresso da revogação: `REVOCATION#v` | A, W | A, W |
| Cursores: `BILLING#SYSTEM` | W | W |

O IaC roda as tarefas do processor com `BILLING_MODE=disabled`. Nesse modo ele ainda lê
`RUN_BILLING` e respeita um cancelamento gravado ali, mas não consome cota. O consumo na
publicação existe no código e só ocorre com enforce, assim como a leitura de `ENTITLEMENT` por P.

A revogação feita pelo worker (parar execuções, cancelar units, liberar cota) também só ocorre
com enforce. Em `shadow`, a perda de acesso só gera um registro de auditoria.

## Prefixos compartilhados no S3

| Prefixo | Escreve | Lê |
|---|---|---|
| `raw/` | A, arquivo e manifesto do agente | A valida a cadeia, planeja e mostra o volume recebido; P normaliza |
| `tmp/` | P, saída de cada tentativa | P, na unit seguinte e na publicação |
| `normalized/` | P, ao publicar | nenhum leitor além da conferência de hash na promoção |
| `reconciliation/` | P, ao publicar | A lê o `run-manifest.json`; `PublishedReader` lê parquet, mas nenhuma rota o usa ainda |
| `serving/` | P, ao publicar | A confere e assina; o navegador baixa |
| `audit/` (outro bucket) | P, na entrega da outbox | nenhum leitor de negócio encontrado |

As etapas do processor não leem `normalized/` nem `reconciliation/` umas das outras. Elas leem
a saída em `tmp/`, que só é promovida ao prefixo final na publicação. Apagar `tmp/` cedo demais
quebra um run em andamento.

O formato dos arquivos de controle está em `cnes_contracts.manifests`: `RawManifest`,
`OutputManifest` e `RunManifest`. Quem lê os dois primeiros recodifica o manifesto e exige os
mesmos bytes. Por isso um campo novo com default já basta para o leitor novo recusar um manifesto
antigo. O `RunManifest` só passa por conferência de hash e validação.

## Permissões: o IaC da API não cobre tudo

Segundo `infra/opentofu/modules/runtime-iam/task-roles.tf`, a política da API não concede:

- `UpdateItem` e `DeleteItem` nas partições de tenant fora de `#RAW#`;
- `Query` no índice `gsi2`, usado para localizar reserva de cota
  (`dynamodb_quota_settlement.py`);
- acesso a `ENV#`, `BILLING#`, `BILLING_ACCOUNTS`, `STRIPE_*` e `PLAN_VERSION#`.

A lista não é exaustiva. `Query` em toda partição de tenant está na política, e só vale em produção
depois do apply de IAM do dono.

O código da API usa essas chaves nos caminhos descritos acima. Não foi verificado se outra
política, fora deste módulo, completa o acesso. A política do processor cobre `ENV#prod` e os
itens de tenant, mas não `BILLING#`.

## O que isso implica para separar serviços

- **Os apps não se importam, mas dividem o banco.** A independência do `.importlinter` vale para
  código. Trocar o formato de um run exige coordenar API, processor e worker de cobrança; ver
  [como evoluir com segurança](coupling.md#como-evoluir-com-segurança).
- **API e processor dividem o ciclo de vida do run.** Os dois mudam o estado e iniciam
  execuções. O que evita conflito é a escrita condicional na mesma tabela. Dois bancos
  exigiriam escolher um único dono do run.
- **Cobrança é a separação mais cara.** Run com cota, e tenant ou agente com capacidade, são
  gravados numa transação só. Em outro serviço, isso vira reserva e compensação.
- **Serving é a fronteira mais limpa.** O processor publica; a API lê o ponteiro, a versão e o
  `run-manifest.json`, confere o direito de uso e assina a URL do documento. O contrato é pequeno
  e imutável, exceto o ponteiro.
- **Auditoria já é quase separada.** Só depende da outbox e do bucket dela. O que a prende é o
  formato de `OutboxEvent`.
- **O agente está isolado do banco e do S3.** Ele só conhece o HTTP da API. Em troca, a API é o
  caminho de todos os bytes enviados.
