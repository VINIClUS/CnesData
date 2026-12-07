# Edge Jobs raw (#294)

O caminho raw (`/api/v1/edge/*`) é o único protocolo do agente desde o MIG-014: o
protocolo legado `/api/v1/jobs` saiu do agente e do servidor. O upload raw passa sempre
por `central_api`; o agente não recebe chaves AWS.

## Infraestrutura AWS

`deploy/aws/raw/main.tf` cria tabelas e buckets separados para `dev` e `prod`,
seis GSIs, TTL `expires_at`, versionamento, criptografia e IAM por ambiente.
Aplicar com backend remoto de estado protegido; o estado contém as chaves IAM.
Antes do apply, confirmar `aws sts get-caller-identity` = `836651842853` e
`terraform plan` sem alterações em recursos fora de `cnesdata-raw-*`.

Só a imagem legada congelada da prod da VPS lê `RAW_BACKEND=aws`,
`RAW_DYNAMODB_TABLE`, `RAW_S3_BUCKET`, `RAW_AWS_REGION`, `RAW_AWS_ACCESS_KEY_ID` e
`RAW_AWS_SECRET_ACCESS_KEY`, e o boot dela verifica o acesso à tabela e ao bucket. O código
atual não lê essas variáveis: `PROFILE=aws` usa só a cadeia de credenciais do provider e
recusa `RAW_BACKEND`/`RAW_AWS_*` no boot (`raw_backend=forbidden`).

## VPS

O stack dev da VPS foi aposentado em 2026-12-06 (`dev.*`, `api.dev.*` e
`storage.dev.*` respondem 410). A prod da VPS segue na imagem legada congelada até o
delivery #473 trocar a API; não despachar `deploy-main.yml` depois que o cutover chegar
ao `main` (ver `deploy-main.md`). Tabelas e objetos raw de `prod` ficam preservados
para replay. Para o agente, rollback é restaurar o canal anterior no manifesto de
release (`dumpagent-release.md`).

## Enqueue e smoke local

No profile `local`, definir `RAW_LOCAL_TOKEN` na API e no agente. O agente
envia `X-Raw-Token` e `X-Raw-Agent-Id`; a API associa o tenant configurado.
Na VPS, a identidade vem apenas do certificado mTLS validado pelo Caddy.

Criar os dez jobs com:

```bash
curl -fsS -X POST "$CENTRAL_API_URL/api/v1/admin/raw-jobs/enqueue" \
  -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H 'Idempotency-Key: smoke-2026-09' \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"354130","agent_id":"AGENT_ID","competencia":"2026-09"}'
```

Repetir a mesma chave devolve os mesmos dez IDs. A opção `sources` limita
as fontes (`CNES_LOCAL`, `SIHD`, `BPA_MAG`, `SIA_LOCAL`);
`cnes_snapshot_mode=DELTA` só altera CNES. Reutilizar a chave com outro
pedido durante 24 horas retorna 409.

O smoke opt-in do CI Windows usa a label `run-raw-smoke`. Ele cria as fixtures
CNES, SIHD, BPA e SIA, inicia `central_api` real no profile `local`, executa
o binário, aguarda os dez jobs em `SUCCEEDED`, reproduz o enqueue
e reinicia o agente. Os testes Go de outbox cobrem interrupções antes e depois
do upload, replay do spool, erro transitório e perda de fence.
