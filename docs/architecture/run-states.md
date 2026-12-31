# Estados da run

O que é: os estados de run, dispatch, unit e outbox, quais mudanças são permitidas e que prova
existe para cada regra. Leia antes de mudar uma transição, ao investigar um estado estranho ou para
saber se um modelo formal cobre a sua mudança. O fluxo completo está em [run-saga.md](run-saga.md).

As tabelas de transição de run e unit ficam em
`packages/cnes_domain/src/cnes_domain/control_plane/transitions.py`. O dispatch não tem tabela: as
guardas ficam nas escritas, em `dynamodb_dispatch.py` e `dynamodb_dispatch_start.py`, dentro de
`packages/cnes_infra/src/cnes_infra/control_plane_store`.

## Run

Uma run processa um dataset de um tenant em uma competência.

```mermaid
stateDiagram-v2
    [*] --> PLANNED
    [*] --> WAITING_INPUTS
    PLANNED --> WAITING_INPUTS
    PLANNED --> PROCESSING
    PLANNED --> CANCEL_REQUESTED
    WAITING_INPUTS --> PROCESSING
    WAITING_INPUTS --> FAILED
    WAITING_INPUTS --> CANCEL_REQUESTED
    PROCESSING --> PUBLISHING
    PROCESSING --> FAILED
    PROCESSING --> CANCEL_REQUESTED
    PUBLISHING --> PUBLISHED
    PUBLISHING --> PUBLISHED_DEGRADED
    PUBLISHING --> FAILED
    CANCEL_REQUESTED --> CANCELED
    PUBLISHED --> [*]
    PUBLISHED_DEGRADED --> [*]
    FAILED --> [*]
    CANCELED --> [*]
```

- A criação com reserva de cota nasce em `WAITING_INPUTS`. Não há código de produto que crie run em
  `PLANNED`.
- `PUBLISHED_DEGRADED` quer dizer publicado sem alguma fonte opcional. As fontes que faltaram ficam
  em `missing_sources`.
- `PUBLISHED` e `PUBLISHED_DEGRADED` não garantem que o pointer aponta para a run. Ela pode ter sido
  ultrapassada depois ou já ter publicado superada por outra mais nova (ver
  [qual run fica no pointer](run-saga.md#qual-run-fica-no-pointer)).
- Basta uma unit em `FAILED_FINAL` para a run ir a `FAILED`, se ela normaliza uma fonte obrigatória
  ou é de uma etapa posterior (`decide_fan_in`).
- De `PUBLISHING` não se cancela. No código, a saída para `FAILED` é a revogação de billing.

## Dispatch

Um dispatch é uma tentativa de executar uma wave, o grupo de units prontas para rodar juntas. O
**bind** é a gravação que liga o dispatch à execução iniciada no Step Functions.

```mermaid
stateDiagram-v2
    [*] --> RESERVED
    RESERVED --> STARTING: reivindica o início, com semáforo
    RESERVED --> STARTED: bind, sem semáforo
    RESERVED --> TERMINAL: cancelado antes do envio, ou compensação sem semáforo
    STARTING --> STARTED: bind
    STARTING --> TERMINAL: fim, compensação ou envio recusado
    STARTED --> TERMINAL: fim ou compensação
    TERMINAL --> [*]
```

- `TERMINAL` guarda um resultado: `SUCCEEDED`, `FAILED` ou `CANCELED`.
- `STARTING` só aparece com a política de produção, que liga o semáforo do ambiente.
- Repetir a wave ou abrir a seguinte não reabre o dispatch: grava outra **geração** no mesmo item,
  com outro `dispatch_id`. O anterior precisa estar em `TERMINAL`, ou vencido e sem reivindicação de
  início, e nenhuma unit dele pode ter lease vivo. A run precisa estar em `PROCESSING`.
- Se o início é recusado de vez, o dispatch vai a `TERMINAL` com `FAILED`. Com erro ambíguo, fica em
  `STARTING` até a execução aparecer (ver [run-saga](run-saga.md#quando-o-envio-é-recusado)).

## Unit

Uma unit é uma etapa de trabalho sobre uma partição: normalizar, reconciliar ou materializar.

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> LEASED: claim
    LEASED --> SUCCEEDED: commit
    LEASED --> SUCCEEDED_DEGRADED: falha final de fonte opcional
    LEASED --> FAILED_RETRYABLE: erro com tentativa restante
    LEASED --> FAILED_FINAL: falha final
    FAILED_RETRYABLE --> LEASED: novo claim
    PENDING --> CANCELED: run cancelada
    LEASED --> CANCELED: run cancelada
    FAILED_RETRYABLE --> CANCELED: run cancelada
    SUCCEEDED --> [*]
    SUCCEEDED_DEGRADED --> [*]
    FAILED_FINAL --> [*]
    CANCELED --> [*]
```

- `SUCCEEDED_DEGRADED` só vale para a etapa de normalização de uma fonte opcional, com código de
  erro e sem saída (`_validate_degradation`). A run segue sem essa fonte.
- Um lease vencido pode ser retomado. O estado continua `LEASED`, mas dono, `attempt` e
  `fencing_token` mudam.
- `CANCELED` exige a run em `CANCEL_REQUESTED`.

## Outbox

A outbox é a fila de eventos gravada na mesma transação da mudança que eles descrevem. Não há enum
de estado: o que vale é `delivered_at` estar vazio ou preenchido.

```mermaid
stateDiagram-v2
    [*] --> Pendente
    Pendente --> Pendente: entrega falhou
    Pendente --> Entregue: gravado no S3 e marcado
    Entregue --> [*]
```

Não existe estado de descarte (dead letter). Um evento cuja entrega falha continua pendente, sem
limite de tentativas, e volta quando o cursor recomeça. A entrega é **ao menos uma vez**; repetir
não duplica, porque as chaves no S3 são fixas por evento.

Um evento que não decodifica também continua pendente e conta como falha, sem impedir a entrega dos
outros nem o avanço do cursor. Ele falha a cada volta, até a correção manual. O log
`outbox_event_unreadable` traz a chave do item.

## Invariantes e provas

Uma **invariante** é uma regra que precisa valer em qualquer ordem de eventos. Os modelos TLA+ em
`formal/control_plane` exploram essas ordens em uma versão pequena do protocolo. Eles não executam o
código Python. Um **job**, na tabela, é um pedido de extração feito a um agente do edge. Os modelos
e o TLC estão descritos em
[modelos TLA+ do control plane](../quality/formal-and-contracts.md#modelos-tla-do-control-plane).

| Invariante | Em palavras | Guarda no código | Modelo |
|---|---|---|---|
| `CompletedBeforeBindNotCanceled` | Wave terminada antes do bind não vira cancelada, salvo se o cancelamento da run foi pedido | `completed_before_bind`; `_late_bind_units` | `DispatchBind` |
| `FinishedRunBindsWithoutError` | Run em `PUBLISHING` ou encerrada, com a wave pronta, aceita o bind tardio | `bind_run_dispatch`, `_late_bind_units` | `DispatchBind` |
| `HealthyRunNeverCompensated` | Perder a corrida do bind não para a execução de uma run saudável | `bind_started_dispatch` | `DispatchBind` |
| `NoCommitAfterCancel` | Dispatch cancelado não recebe commit | `validate_dispatch_lease` | `DispatchBind` |
| `FinishedRunFinal` | Run encerrada não muda de estado | `transition_run` | `DispatchBind` |
| `NoStaleFenceCommit` | Dono antigo não grava | `validate_unit_fence`, `validate_job_fence` e escrita condicional | `RunLifecycle` |
| `OneHolderPerFence` | Cada token tem um só dono | `claim_run_unit`, `claim_job` (somam um e gravam com condição) | `RunLifecycle` |
| `NoTakeoverOfLiveLease` | Lease vivo não é tomado | `unit_is_claimable`, `job_is_claimable` | `RunLifecycle` |
| `NoRenewOfExpiredLease` | Lease vencido não é renovado (só jobs do edge) | `validate_job_fence` | `RunLifecycle` |
| `NoCommitOutsideProcessing` | Unit só grava com a run em `PROCESSING` | `_leased_unit_context` | `RunLifecycle` |
| `LegalTransitions` | Só mudanças da tabela acontecem | `transition_job`, `transition_run`, `transition_run_unit`; o fim de job confere `LEASED` em `_leased_job` | `RunLifecycle` |
| `TerminalStatesFinal` | Estado final não muda | As mesmas | `RunLifecycle` |
| `DeliveredHasEffect` | Entregue implica gravado no destino | `dispatch_once` (grava, depois marca) | `Outbox` |
| `NoEffectTwice` | Repetir a entrega não duplica o efeito | `S3ObjectStore.put` (só cria) | `Outbox` |
| `DeliveryIsFinal` | A marca de entrega não muda | `mark_outbox_delivered` | `Outbox` |

As guardas de lease e fence estão em
`packages/cnes_infra/src/cnes_infra/control_plane_store/_claim_actions.py` e `dynamodb_claims.py`.

O `tests/formal/test_tla_conformance.py` compara as tabelas de transição de job, run e unit do
código com as de `RunLifecycle.tla`. Outros dois testes noturnos exercitam o adapter do DynamoDB,
sem usar os modelos: `73-claim-simulation.sh` (claims e outbox) e `71-gate-differential.sh`
(semáforo), em `scripts/quality/nightly.d`. O TLC, que verifica os modelos, roda por
`scripts/quality/tlc.sh` no workflow noturno `.github/workflows/quality-nightly.yml` e em PR com o
label `run-quality-heavy`.

## O que nenhum modelo cobre

A lista vale para os modelos TLA+. Um item pode ter teste comum.

- O semáforo do ambiente, o fence de promoção e a cota mensal de execuções.
- A reivindicação do início (`STARTING`), a falha do `StartExecution` e a recuperação dela.
- O `reconcile` e a falha do `StopExecution`.
- O esgotamento das cinco tentativas de bind. O modelo repete sem limite.
- Falha do `confirm` ou do callback de início depois que a wave terminou, e a resposta perdida de um
  bind já gravado ou de um commit de unit.
- A criação com reserva em `WAITING_INPUTS`. Nas units, `RunLifecycle.tla` só parte de run em
  `PLANNED` (`Init`).
- As diferenças entre `central_api` e `data_processor`: `DispatchBind` tem um só coordenador.
- Mais de uma wave ou de uma geração de dispatch.
- O vencimento do lease do dispatch, e lease de unit e estado do dispatch no mesmo modelo.
- O limite de três tentativas.
- Parte das condições de `SUCCEEDED_DEGRADED`. A fonte opcional está no modelo; a etapa de
  normalização, o código de erro e a falta de saída, não.
- A promoção de objetos, o manifest da run e a troca do pointer junto com a outbox.
- A criação do evento, a posição do cursor da outbox e a falha entre os dois objetos que a entrega
  grava. O modelo tem um objeto só.
- Billing: reserva, consumo, inbox da Stripe e revogação.
- **Progresso** (liveness): os modelos checam que nada errado acontece, não que a run termina.

Os defeitos abertos estão em
[limitações conhecidas](run-saga.md#limitações-conhecidas).
