# ADR 0005: Transactional outbox

Este registro explica como os eventos de auditoria saem do DynamoDB e chegam ao S3 sem se
perder. Leia antes de criar uma mudança de estado que precise de auditoria, ou de mexer na entrega.

## Status e data

Aceita em 2026-08-16, na [spec do plano de dados](
../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md).

O dispatcher (código que entrega os eventos) veio na issue #126 e no PR #136, de 2026-09-05.
A leitura paginada com cursor veio na issue #374, em outubro de 2026. Links em Fontes.

## Contexto

O estado do sistema fica no DynamoDB e a auditoria fica no S3. São duas escritas em serviços
diferentes, sem transação comum. Se o processo cair entre elas, o evento se perde.

Transactional outbox (caixa de saída transacional) resolve isso: o evento é gravado na mesma
transação do estado e entregue depois. Não confunda com a outbox do agente Go, um arquivo local
(bbolt) com envios pendentes para a API.

## Decisão

- A mudança de estado grava um `OutboxEvent` na mesma transação.
- Um dispatcher separado entrega o evento ao `AuditSinkPort`, a porta de auditoria.
- Só depois da entrega o evento é marcado como entregue.
- A garantia é "ao menos uma vez": o mesmo evento pode ser enviado de novo.

```mermaid
sequenceDiagram
    participant A as API ou processor
    participant D as DynamoDB
    participant W as Dispatcher
    participant S as S3
    A->>D: transação com estado e evento
    W->>D: lê uma página de pendentes
    loop cada evento da página
        W->>D: relê o evento
        W->>S: grava o evento com retenção
        W->>D: marca como entregue
    end
    W->>D: avança o cursor
```

## Motivo

A spec chama o `OutboxEvent` de "primitiva interna para entrega confiável de eventos de
domínio/auditoria". Se a auditoria falhar depois do commit, o evento fica pendente e é tentado de
novo. Um critério de aceitação exige: "Falha do audit sink após commit não perde o evento
publicado".

A spec também diz que o DynamoDB Streams (fluxo de mudanças da tabela) pode acelerar o
dispatcher, mas não substitui os eventos de negócio explícitos. A spec de adapters,
citada em Fontes, põe entre os não objetivos a entrega exatamente uma vez quando o processo cai.

## Consequências

### Boas

- `_event_action`, em [dynamodb_publication.py](
  ../../packages/cnes_infra/src/cnes_infra/control_plane_store/dynamodb_publication.py),
  coloca o evento dentro da transação do estado.
- `dispatch_once`, em
  [outbox/dispatcher.py](../../packages/cnes_domain/src/cnes_domain/outbox/dispatcher.py), marca a
  entrega só depois da gravação e segue para o próximo evento quando um falha.
- O cursor (marca de onde a leitura parou) avança mesmo quando a releitura, a entrega ou a
  marcação de um evento falha (`dispatch_once` trata essas falhas por evento).
- `DynamoOutboxCursor`, em [dynamodb_outbox_cursor.py](
  ../../packages/cnes_infra/src/cnes_infra/control_plane_store/dynamodb_outbox_cursor.py), usa
  compare-and-swap (só grava se ninguém mudou antes): um dispatcher não desfaz o avanço de outro.
- Segundo o código, `S3ObjectLockAuditSink`, em [s3_object_lock_sink.py](
  ../../packages/cnes_infra/src/cnes_infra/audit/s3_object_lock_sink.py), grava com retenção no
  modo COMPLIANCE. Reenvio idêntico é aceito se a retenção já gravada bastar; outro
  conteúdo com o mesmo identificador, não.

### Ruins

- Um evento cuja releitura, entrega ou marcação sempre falha continua pendente e é retentado
  quando o cursor dá a volta. `DispatchResult` só tem contadores: sem fila de mortos, limite de
  tentativas ou espera crescente.
- Um registro que não decodifica (não vira um `OutboxEvent` válido) não é entregue e espera
  correção manual. `read_outbox_page` o pula, registra a chave no log e o conta em
  `OutboxPage.unreadable`; `dispatch_once` soma esse total às falhas. O cursor avança e os outros
  eventos saem. A cada volta do cursor o registro falha de novo, e a tarefa termina com código 1.
  Até a [issue #820](https://github.com/VINIClUS/CnesData/issues/820), ele travava a página
  inteira. Não procuramos um caminho de produção que grave um registro assim.
- Cada execução trata só uma página de até 100 eventos.
- A entrega periódica precisa de um agendamento. Segundo o IaC
  (infraestrutura como código), o
  [módulo de schedulers](../../infra/opentofu/modules/schedulers/main.tf) cria um a cada 30
  minutos, mas só quando recebe o ARN (identificador AWS) da tarefa. O padrão é nulo.
- O [runbook de entradas de produção](../runbooks/opentofu-prod-inputs.md) registra `null` no
  apply (aplicação da infraestrutura) de 2026-12-14 e diz que nenhum agendamento existia. Sem
  ele, os eventos se acumulam pendentes. O estado atual não foi verificado.
- Cada mudança auditável gasta um dos 100 itens permitidos por transação.
- Nem toda escrita passa pela outbox. Por exemplo, `_put_direct`, em
  [dynamodb_adapter.py](../../packages/cnes_infra/src/cnes_infra/control_plane_store/dynamodb_adapter.py),
  grava tenant, membership (vínculo de usuário) e agente sem evento.

## Fontes

- [Spec do plano de dados](
  ../superpowers/specs/2026-08-16-parquet-data-plane-orchestration-design.md)
  e [spec de adapters](
  ../superpowers/specs/2026-08-28-cnesdata-phase2-readiness-and-adapter-hardening-design.md)
- [Issue #126](https://github.com/VINIClUS/CnesData/issues/126),
  [PR #136](https://github.com/VINIClUS/CnesData/pull/136) e
  [issue #374](https://github.com/VINIClUS/CnesData/issues/374)
- [ADR 0001: DynamoDB como control plane](0001-dynamodb-control-plane.md)
- [Entrega da outbox na saga](../architecture/run-saga.md#passo-a-passo) e
  [estados da outbox](../architecture/run-states.md#outbox)
