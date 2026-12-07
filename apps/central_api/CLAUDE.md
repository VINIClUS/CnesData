# central_api — FastAPI ingestion + job orchestration

## Executive Summary

Servidor FastAPI que recebe manifests raw do `dump_agent_go` (`/api/v1/edge/*`),
expõe dashboard API, device flow, provisionamento mTLS e rotas administrativas.
A ingestão legada em `landing.extractions` está aposentada (MIG-012): sem escrita
de landing nem URL presigned. Expõe OpenAPI em `/openapi.json`.

## Role

**Central orchestrator**. Único ponto de entrada HTTP do sistema.
Horizontalmente escalável; o lifespan não agenda nenhuma background task de
lease (reaper removido em MIG-012). Sob a política de produção, a única task é o
watcher de credencial (60 s, `cnes_infra.aws.credentials`), cancelado no shutdown.

## Functionalities

- `GET /api/v1/system/health` — healthcheck sem banco; `db_connected: true` fixo (smoke do deploy)
- `POST /api/v1/admin/raw-jobs/enqueue` — cria até dez jobs raw idempotentes por competência
- `GET /api/v1/agents/whoami` — identidade do cert mTLS (`require_agent_cert`); smoke do `register`
- AuthMiddleware (OIDC, só `PROFILE=aws`) — Bearer + `X-Tenant-Id` em /api/v1/dashboard/*
- `/api/v1/dashboard/auth/me` (OIDC) e `/memberships`; no perfil local, `GET /api/v1/auth/me`
- `GET /api/v1/dashboard/serving/{dataset_name}/{document_name}` — única leitura de produto: só o
  pointer `current`; dataset fora de `build_source_catalog()` → 404 `dataset_unknown`; conteúdo
  ativo ausente → 503 `active_serving_unavailable`, sem fallback a versão anterior nem a Postgres.
  `PROFILE=aws`: 200 `{url, version_id, expires_in}` com `Cache-Control: private, no-store`, sem
  `Location`; URL assinada e object key nunca em log nem `repr` (`ServingEnvelope`,
  `SignedServingGrant`)
- `POST /api/v1/activate/confirm` — RFC 8628; `get_activation_gate` por perfil (OIDC +
  `MembershipAuthorizer` em aws, cookie local do tenant), 10/min, log `activation_confirmed`
- /oauth/device_authorization, /oauth/token — device flow, na raiz (o `dumpagent register` fixa
  esses paths)
- /provision/cert, /provision/cert/rotate — cert enrollment + rotation (`agent_runtime.py`: registro
  de certificados e refresh SQLite/DynamoDB; sem CA → 503 `cert_authority_unavailable`)

- `/api/v1/billing/{accounts,accounts/{id}/transfer,checkout,portal,status}` + `POST
  /api/v1/billing/webhooks/stripe` — montados sempre. `PROFILE=local|aws` com `disabled`:
  404 `billing_disabled` (status responde `disabled`; webhook 404 sem ler o body). `stripe`
  (só aws): `billing_deps.install_billing` sobrescreve as dependências dos routers (principal
  OIDC + `MembershipAuthorizer`); segredos só no `StripeClient`/verificador.
- `POST /accounts` com chave nova para tenant já vinculado devolve a conta existente (201) via
  `get_tenant_account` forte + `require_billing_owner`; Customer em `billing_customers.py`.
- Gates 17B (`ApiBillingGates` de `composition.api_billing_gates`, uma composição por modo):
  `POST /api/v1/billing/accounts/{id}/tenants` (tenant + links + capacidade + membership
  `gestor` do criador, com o `oidc_issuer` do token, numa transação; membership órfã → 409),
  `POST /api/v1/admin/billing/{id}/revoke` (fora do router de token legado), gate de agente
  novo em `require_edge_agent` e gate de serving antes de emitir URL/stream (leitura forte).
- Shadow (`stripe`+`shadow`): `ApiBillingGates.observer` audita `entitlement.shadow_denied`
  sem mudar a resposta (agente novo, serving, tenant); fora disso é nulo. Ver runbook.
- Onboarding (conta nova): `POST /billing/accounts` sem `X-Tenant-Id` cria conta do próprio
  usuário sem link (capacidade semeada zerada) → checkout → `POST /accounts/{id}/tenants`
  como dono. Com `X-Tenant-Id`, exige `gestor` e vincula o tenant.
- `POST /api/v1/public/leads` — captação pública do formulário de contato (sem auth).
  Persiste via `PublicLeadStore` (SQLite local, DynamoDB `PUBLIC_LEADS` aws), `202`,
  `422` payload inválido, `429` + `Retry-After` acima de `LEADS_RATE_LIMIT` (slowapi, chave =
  `client_ip()` em `ratelimit.py`: só confia em `X-Forwarded-For` quando o peer do socket
  está em `TRUSTED_PROXY_CIDRS`; caso contrário usa sempre o IP do socket — ver Gotchas),
  `503 leads_unavailable` se o armazenamento falhar.
- CORS explícito: `CORS_ALLOWED_ORIGINS` (lista separada por vírgula; `*` é ignorado).
  `CORSMiddleware` é o middleware mais externo para responder preflight antes do Auth.
  `cors_policy(os.environ)` decide em `create_app()`: só com `PROFILE=aws` e
  `AWS_PRODUCTION_POLICY=true` vale a política exata (origem `https://cnesdata.com.br`,
  GET/POST, `Authorization`/`Content-Type`/`X-Tenant-Id`, sem credentials, `max_age=600`,
  ignora `CORS_ALLOWED_ORIGINS`); flag inválida sob `PROFILE=aws` falha no boot. Fora disso,
  a lista acima com credentials (cookie HttpOnly do perfil local).

## Objectives

- p99 de rotas Postgres-only < 200ms
- Zero cross-tenant leak (RLS + middleware + teste contratual)
- Uptime 99.9% (single-replica inicialmente; rolling restart no k8s suporta)

## Limitations

- **Não executa jobs** — só orquestra (execução fica no `data_processor`)
- **Não lê Firebird/SIHD direto** — todo dado chega via `dump_agent_go`
- **Não processa Parquet** — manifests apontam para artefatos; processamento fica no worker
- **Auth dividido por superfície** — dashboard usa Bearer JWT; agentes usam
  device flow + mTLS; rotas admin dev ainda usam token simples onde indicado
- **mTLS termina no Caddy** — `client_auth verify_if_given` nos vhosts `api.*`
  repassa o cert em `X-SSL-Client-Cert` (DER base64); `agent_auth.py` só aceita
  o header de `TRUSTED_PROXY_CIDRS`, revalida cadeia/serial/refresh e vincula
  o tenant. No perfil aws o lifespan sobrescreve `raw_jobs.get_edge_identity` com
  `edge_identity_from_cert` (fingerprint = SHA-256 do DER) e compõe as dependências raw.

## Requirements

**Runtime deps (apps/central_api/pyproject.toml):** `fastapi`, `uvicorn`,
`sqlalchemy`, `psycopg`, `cnes_domain`, `cnes_infra` (`storage/*`, `telemetry`).

**Env vars:**

| Var | Obrigatória | Descrição |
|---|---|---|
| `PROFILE` | sim | `local` ou `aws`; outro valor falha no boot com `profile_required` |
| `/run/config/config.json` | não (host gate) | Objeto JSON de strings aplicado ao env antes do `.env` (`cnes_infra.config.carregar_config_json`); recusa conflito com o env e chaves de credencial/endpoint (inclusive `AWS_CONFIG_FILE`/`AWS_SHARED_CREDENTIALS_FILE`) |
| `AWS_CONFIG_FILE` | sim (target `production`) | `/etc/cnesdata/aws-config` da imagem (0444): `[default]` só com `credential_process = /usr/bin/timeout 5 /usr/local/bin/cnesdata-aws-credentials /run/credentials/aws-credentials.json`. O leitor (`docker/aws_credentials.py`, stdlib, `-IS`) valida o JSON v1 que o host publica (Roles Anywhere no host) e falha fechado com `credentials_json=<código> path=`; o botocore renova na janela advisory sem restart. O compose do host não tem `environment` (bind de diretório `:ro` em `/run/credentials`) |
| `AWS_SHARED_CREDENTIALS_FILE`, `AWS_EC2_METADATA_DISABLED` | sim (target `production`) | `/dev/null` e `true`, da imagem. O `production-entrypoint` exige os cinco settings (com `PROFILE=aws` e `AWS_PRODUCTION_POLICY=true`), sai com 2 e `key=value` para chave estática, perfil, web identity, provider de container, `AWS_CREDENTIAL_FILE` ou `BOTO_CONFIG`, e roda o leitor como preflight (stdout descartado) antes do `exec` do uvicorn |
| `S3_*` (`S3_ENDPOINT_URL`, `S3_PUBLIC_ENDPOINT_URL`, `S3_REGION`, `S3_BUCKET`, `S3_ADDRESSING_STYLE`) | não | Sem leitor em `central_api` desde MIG-012 (presign legado removido); seguem definidas em `cnes_infra.config` |
| `API_HOST` | opcional | Default `0.0.0.0` |
| `API_PORT` | opcional | Default `8000` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | opcional | Tracing (se OTel SDK instalado) |
| `BILLING_MODE` | não | `disabled` (default) \| `stripe` (só `PROFILE=aws`); demais `BILLING_*`/`STRIPE_*`: `.env.example` |
| `ADMIN_TOKEN` | opcional | `X-Admin-Token` das rotas admin (`deps.require_admin_token`); vazio = 503 `admin_disabled` |
| `RAW_LOCAL_TOKEN` | sim (profile local raw) | Token próprio do agente para `/api/v1/edge/*` |
| `RAW_BACKEND`, `RAW_AWS_*` | proibidas | Sob `PROFILE=aws` falham no boot (`raw_backend=forbidden`) |
| `AUTH_CA_CERT_PATH`, `AUTH_CA_KEY_PATH` | não | PEM da CA raiz; ausentes → provisionamento 503 |
| `AUTH_DEVICE_VERIFICATION_URI` | sim (no boot) | Public URL of dashboard /activate page |
| `AUTH_DEVICE_CODE_TTL` | não | seconds; device_code TTL (default 600) |
| `AUTH_ACCESS_TOKEN_TTL` | não | seconds; access_token TTL (default 300) |
| `AUTH_CERT_TTL_DAYS` | não | leaf cert validity (default 90) |
| `TRUST_X_FORWARDED_PROTO` | não | `true` atrás de proxy TLS-terminating confiável; default `false` |
| `TRUSTED_PROXY_CIDRS` | não | CIDRs separados por vírgula confiáveis para `X-Forwarded-For` no rate limiter; default vazio = nunca confia em XFF |

**Local run:**
```bash
PROFILE=local TENANT_ID=354130 DATA_DIR=./data \
  uv run uvicorn central_api.app:create_app --factory --reload
```

## Module Map

| Arquivo | Responsabilidade |
|---|---|
| `src/central_api/app.py` | `create_app()` factory — FastAPI + lifespan + middleware + routers |
| `src/central_api/deps.py` | `lifespan` (perfis local/aws), overrides de edge, serving e ativação |
| `src/central_api/agent_runtime.py`, `activation.py` | Stores de agente/leads por perfil; gate de ativação |
| `src/central_api/middleware.py` | `AuthMiddleware` (OIDC + gate de tenant) |
| `src/central_api/routes/health.py` | `/api/v1/system/health` — sem banco |
| `src/central_api/routes/dashboard.py` | `/api/v1/dashboard/auth/me`, `/memberships` |
| `src/central_api/routes/serving.py` | `/api/v1/dashboard/serving/{dataset}/{doc}` — leitura pointer-only (stream local ou envelope 200 aws) |
| `src/central_api/routes/oauth.py` | device flow na raiz + `activation_router` em `/api/v1` |
| `src/central_api/routes/provision.py` | cert enrollment |
| `src/central_api/routes/provision_rotate.py` | cert rotation |
| `src/central_api/routes/billing*.py`, `stripe_webhook.py` | Billing Owner API + webhook Stripe (BIL-020/021); composição em `billing_deps.install_billing` |
| `src/central_api/bootstrap.py` | `python -m central_api.bootstrap` — primeiro usuário do profile local |
| `src/central_api/local_backup.py` | `python -m central_api.local_backup {create,restore}` — backup/restore do profile local |

## Gotchas

- **Rota pública `/api/v1/public/*`** é isenta em `AuthMiddleware`; nunca use `Depends(require_auth)`
  nela nem exponha dados de tenant. O limiter compartilhado vive em `central_api/ratelimit.py`.
- **`TRUSTED_PROXY_CIDRS` vazio (default) faz o rate limiter ignorar `X-Forwarded-For` por
  completo** e usar sempre o IP do socket. Só popule com os CIDRs reais do proxy (Caddy/nginx)
  — nunca com `0.0.0.0/0` ou similar, senão qualquer chamador pode forjar XFF e contornar o
  limite (issue #235).
- **CORS nunca com `*`**: `cors_origins()` em `app.py` descarta wildcard; cada ambiente define
  só a origem do dashboard (`deploy/{dev,prod}` compose). Preflight de origem desconhecida → 400.

- **Tenant vem só de credencial (#260):** `X-Tenant-Id` sozinho não define
  tenant. `require_tenant_header` (async, Bearer + membership) ou o cert mTLS
  (`require_agent_cert`) chamam `set_tenant_id()`. Dependência que define
  tenant precisa ser `async` — dep sync roda no threadpool e o ContextVar não
  chega ao endpoint.
- **`test_smoke.py`** requer docker-compose completo (API + MinIO + DB) —
  marcado `[e2e, postgres]` e pulado no filtro padrão de CI. `conftest.py`
  sobe o profile `dev` (`docker compose --profile dev`); sem licença AIStor
  em `./minio.license`, `minio` nunca fica `healthy` e o compose aborta —
  ver comentário do serviço `minio` em `docker-compose.yml`.
- **Prova de adoção da credencial é contrato com o host (#473):** em produção o lifespan chama
  `configure_json_stdout("central-api")` antes de tudo e recusa subir sem `custom-process`
  renovável. Eventos JSON do logger `cnes_infra.aws.credentials`: `aws_credentials_refreshed
  key_fp=<sha256[:12]> previous_fp=<fp|none> pid=` (boot e cada geração), `aws_credentials_signed
  key_fp= service=<escopo SigV4> pid=` e `aws_credentials_refresh_failed error=`. O formato fica
  congelado em `test_credential_lifespan.py`; nenhum log leva chave, secret ou token.
