# Evento ilegível na outbox

Use quando o alarme `cnesdata-prod-processor-degraded` disparar e o log mostrar
`outbox_event_unreadable` (#846). Um evento pendente não pôde ser lido e por isso não é entregue à
auditoria. Os demais seguem sendo entregues. O item
fica como está até alguém corrigir. O alarme volta a `OK` entre uma execução e outra, mesmo sem
correção.

Ler e escrever o item exige a credencial do dono; a role de promoção do Jenkins não lê itens.
Região: `us-east-2`.

## Distinguir a causa do alarme e achar a chave

O alarme é compartilhado. Ele também dispara por `processor_execution_probe_failed`,
`processor_entrypoint_failed` e `processor_recovery_completed` com `failed > 0` ou
`reconcile_failed`. Comece buscando `outbox_event_unreadable`: sem resultado no período do alarme,
a causa é uma das outras e este runbook não se aplica.

O log está no grupo `/ecs/cnesdata-prod-processor`, nos streams `audit/`:

```bash
aws logs filter-log-events --region us-east-2 \
  --log-group-name /ecs/cnesdata-prod-processor --log-stream-name-prefix audit/ \
  --filter-pattern '{ $.event = "outbox_event_unreadable *" }'
```

O campo `event` é `outbox_event_unreadable pk=TENANT#_GLOBAL sk=OUTBOX#<hex>`. O `<hex>` é o
`event_id` em UTF-8:

```bash
python3 -c 'import sys; print(bytes.fromhex(sys.argv[1]).decode())' <hex>
```

O log retém 7 dias.

## Ler o item

```bash
umask 077
work="$(mktemp -d)"
aws dynamodb get-item --region us-east-2 --table-name cnesdata-prod-control-plane \
  --consistent-read \
  --key '{"pk":{"S":"TENANT#_GLOBAL"},"sk":{"S":"OUTBOX#<hex>"}}' > "$work/item-original.json"
```

Preserve essa cópia antes de qualquer escrita. O `payload` pode ter dado sensível: não o cole em
issue nem em chat.

## Identificar a causa

Item canônico pendente:

- `entity` é `OUTBOXEVENT`;
- `payload` é uma string JSON com `tenant_id`, `event_id`, `event_type`, `aggregate_id`,
  `payload`, `created_at` e `delivered_at` nulo;
- `event_id` do payload, codificado em hex, é o `<hex>` do `sk`;
- `gsi6pk` é `OUTBOX#PENDING`;
- `gsi6sk` é `<created_at>#<hex>`, com `created_at` em UTC no formato ISO com microssegundos,
  como `2026-01-31T12:00:00.000000+00:00` (no payload o mesmo instante pode terminar em `Z`).

| Causa | O que se vê | Correção |
|---|---|---|
| Ilegível | `payload` ausente, que não é string, JSON inválido ou campo inválido | `payload` |
| Não canônico | `event_id` do payload diverge do `sk` | `payload` |
| Não canônico | `gsi6sk` diverge de `<created_at>#<hex>` | o lado errado: `payload` ou `gsi6sk` |

Para recuperar o valor correto, restaure por point-in-time recovery (35 dias) em uma tabela nova e
leia o mesmo item nela. A tabela restaurada copia o control plane inteiro: apague-a ao terminar.
Sem uma fonte confiável para o valor, não invente: abra uma issue.

## Corrigir

Nunca apague o item. Atualize só o atributo errado, condicionado ao valor antigo exatamente como
está em `item-original.json`.

Confira o valor antes de escrever: a entrega grava o payload no bucket de auditoria com Object Lock
`COMPLIANCE`, e um valor errado não pode ser removido. Se uma entrega anterior já gravou esse
`event_id` no bucket e não marcou o item, um payload diferente entra em conflito em toda execução.
O item segue pendente, conta como falha e não gera `outbox_event_unreadable`: abra uma issue.

`payload` (`$work/valores.json` com `":new": {"S": "<payload corrigido>"}` e `":old"` igual ao
`payload` antigo, com o mesmo tipo):

```bash
aws dynamodb update-item --region us-east-2 --table-name cnesdata-prod-control-plane \
  --key '{"pk":{"S":"TENANT#_GLOBAL"},"sk":{"S":"OUTBOX#<hex>"}}' \
  --update-expression 'SET payload = :new' \
  --condition-expression 'payload = :old' \
  --expression-attribute-values file://$work/valores.json
```

Se `payload` não existe no item, use `--condition-expression 'attribute_not_exists(payload)'` e
omita `":old"`. Para o índice, troque as duas expressões por `SET gsi6sk = :new` e
`gsi6sk = :old`. Falha de condição significa que o item mudou: leia de novo.

## Verificar

Espere a próxima execução de `dispatch-outbox-once` (task `cnesdata-prod-processor-audit`, a cada
30 minutos quando o schedule de audit existe; `scheduler_audit_task_definition_arn` nulo não cria
schedule, e então alguém precisa rodar a task). Releia o item: corrigido e entregue, o `payload`
traz `delivered_at` preenchido e `gsi6pk` e `gsi6sk` somem. A página tem 100 eventos e um cursor;
com mais pendentes que isso, o evento pode levar mais de uma execução.

Ao terminar, apague as cópias locais: `rm -r "$work"`.
