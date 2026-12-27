# ADR 0002: Step Functions como orquestrador

Este registro explica quem dispara o processamento e onde fica a verdade sobre um run. Leia antes de
mexer na state machine, no coordinator ou no executor.

## Status e data

Aceita. Decisão de 2026-08-16 (spec de plano de dados, tabela de adapters da seção 8 e seção 10).
Restringida em 2026-08-29 pela spec de implantação em produção, seção 11.1. Em 2026-10-31, a
emenda de IAM do Step Functions mandou não incluir `Catch` nem configuração de logging (registro
de execução) na state machine, o que muda esses dois pontos da seção 11.1.

## Contexto

Um run (uma execução de processamento) passa por três waves (grupos de units que rodam juntas):
`NORMALIZE`, `RECONCILE` e `MATERIALIZE`. A primeira pode ter várias units (unidades de trabalho) em
paralelo, uma por fonte e subtipo de arquivo. As outras duas têm uma unit cada. O processamento roda
em contêineres sob demanda.
Em produção, a spec de implantação (seção 11.2) limita a uma task de unit por vez.

## Decisão

Usar AWS Step Functions Standard, o serviço de máquinas de estado da AWS. A state machine tem um
único `Map` no modo `INLINE`, com concorrência explícita. Cada item roda um contêiner no Fargate
(sem servidor para administrar) por `ecs:runTask.sync`. A entrada leva só IDs e o limite de
concorrência.

O control plane continua sendo a verdade do run. A state machine executa UMA wave e não conhece a
sequência. O planner do domínio define as dependências entre units (`plan_run`) e indica as
prontas (`ready_units`).

A `central_api` dispara a primeira wave (`RunPlanningService`). As seguintes são disparadas pelo
comando `recover-once` do processor, pelo `PipelineCoordinator`, depois que a execução anterior
termina. A retomada feita dentro da própria execução ainda a vê rodando e, em geral, não reserva
outra wave. A exceção está em
[limitações conhecidas](../architecture/run-saga.md#limitações-conhecidas).

```mermaid
flowchart LR
    A[central_api: primeira wave] --> R[Reserva do dispatch no control plane]
    C[recover-once: waves seguintes] --> R
    R --> S[StartExecution]
    S --> M[Map INLINE]
    M --> F[Tarefas Fargate]
    F --> U[Estado das units no control plane]
    U --> C
```

## Motivo (inferido, não registrado)

Não achamos comparação com outro orquestrador nem justificativa da escolha. A inferência vem do
desenho: a spec de implantação pede processamento sob demanda e custo limitado, e a seção 8 da spec
de operações pede contagem ociosa zero.

Sobre alternativas, há só o seguinte registrado:

- Distributed Map (variante do `Map` para volumes grandes) foi adiado até haver medição (spec de
  plano de dados, seção 10) e depois recusado (spec de implantação, seção 11.1).
- SQS (fila da AWS) não é dependência mínima e nunca é fonte de estado (seção 2 da primeira spec).

## Consequências

### Boas

- O nome da execução é o `dispatch_id`. Se `StepFunctionsExecutor.start` recebe
  `ExecutionAlreadyExists` e a entrada é a mesma, trata como repetição (`_confirm_existing`).
- `validate_production_state_machine` recusa uma máquina fora do contrato.
- Segundo o IaC, a state machine não mantém contêiner ligado entre execuções.
- Falhas `AmazonECS.Unknown` têm nova tentativa com jitter (espera com variação aleatória).

### Ruins

- Há dois estados para conciliar: control plane e execução. `_settle_started` consulta a execução.
- A janela entre iniciar a execução e ligá-la ao dispatch (bind) já gerou defeito: uma unit
  opcional degradada fazia cancelar uma execução sadia
  ([#804](https://github.com/VINIClUS/CnesData/issues/804), corrigido no
  [#805](https://github.com/VINIClUS/CnesData/pull/805)). O
  [#413](https://github.com/VINIClUS/CnesData/issues/413) foi outra corrida, no perfil local.
- A definição não tem `Catch`, como manda a emenda de 2026-10-31, e o validador o proíbe. A falha
  aparece como execução falha, e o coordinator a traduz.
- O avanço entre waves depende de `recover-once` (`ProcessorRecovery.run_once`) rodar de tempos em
  tempos. Ele também retoma runs cuja última task morreu; sem ele, os runs param em `PROCESSING` ou
  `PUBLISHING`. No IaC o schedule só existe com ARN (identificador do recurso) não nulo, e o default
  é nulo. O runbook de entradas registra `null` e nenhum schedule no apply de 2026-12-14. Sem
  schedule, a wave seguinte espera alguém rodar o comando. O estado atual não foi verificado.
- Há um teto de 200 tentativas de execução por mês (`MONTHLY_ATTEMPT_LIMIT`). Só a recusa
  provada do início [devolve a tentativa](../architecture/run-saga.md#a-tentativa-volta-para-a-cota).

## Fontes

- [Spec de plano de dados e orquestração][plano], seções 2, 8 e 10.
- [Spec de implantação em produção][deploy], seções 11.1 e 11.2.
- [Spec de operações de produção][ops], seção 8.
- [Emenda de IAM do Step Functions][iam], de 2026-10-31.
- [Runbook de validação do runtime](../runbooks/aws-runtime-validation.md), seção "`recover-once`
  agendado".
- [Definição da state machine][asl] e [adapter do executor][sfn].
- [Planner][planner], [coordinator][coord], [início e bind][bind] e [recuperação][rec].
- [Cota de execuções][quota] e [módulo de schedulers][sched].
- [Runbook de entradas de produção](../runbooks/opentofu-prod-inputs.md).
- [A run como saga](../architecture/run-saga.md) e
  [estados da run](../architecture/run-states.md).

[plano]: ../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md
[deploy]: ../superpowers/specs/2026-08-29-cnesdata-production-deployment-design.md
[ops]: ../superpowers/specs/2026-08-29-cnesdata-production-operations-design.md
[iam]: ../superpowers/specs/2026-10-31-step-functions-iam-amendment.md
[asl]: ../../infra/opentofu/modules/processing/state_machine.asl.json
[sfn]: ../../packages/cnes_infra/src/cnes_infra/executor/step_functions.py
[planner]: ../../packages/cnes_domain/src/cnes_domain/orchestration/planner.py
[coord]: ../../apps/data_processor/src/data_processor/orchestration/coordinator.py
[bind]: ../../apps/data_processor/src/data_processor/orchestration/coordinator_dispatch_start.py
[rec]: ../../apps/data_processor/src/data_processor/recovery.py
[quota]: ../../packages/cnes_domain/src/cnes_domain/environment_gate/execution_quota.py
[sched]: ../../infra/opentofu/modules/schedulers/main.tf
