# central_api — FastAPI ingestion + job orchestration

## Executive Summary

Servidor FastAPI que recebe manifests raw do `dump_agent_go` (`/api/v1/edge/*`),
expõe dashboard API, device flow, provisionamento mTLS e rotas administrativas.
A ingestão legada está aposentada (MIG-012): sem fila de landing nem URL
presigned. Expõe OpenAPI em `/openapi.json`.

## Role

**Central orchestrator**. Único ponto de entrada HTTP do sistema.
Horizontalmente escalável; o lifespan não agenda nenhuma background task de
lease (reaper removido em MIG-012). Sob a política de produção, a única task é o
watcher de credencial (60 s, `cnes_infra.aws.credentials`), cancelado no shutdown.

## Functionalities

- `GET /api/v1/system/health` — healthcheck sem banco; `db_connected: true` fixo (smoke do deploy)
- `GET /health/ready` — prontidão, fora do OpenAPI e sem auth: consulta o STS (sucesso vale 60 s);
  `200 ready` ou `503 not_ready`
- `/api/v1/edge/*` — claim e heartbeat de jobs raw, upload do objeto e registro do manifesto
  (mTLS, `require_edge_agent`)
- `POST /api/v1/admin/raw-jobs/enqueue` — cria até dez jobs raw idempotentes por competência
- `GET /api/v1/agents/whoami` — identidade do cert mTLS (`require_agent_cert`); smoke do `register`
- AuthMiddleware (OIDC, só `PROFILE=aws`) — Bearer + `X-Tenant-Id` em /api/v1/dashboard/*
- `/api/v1/dashboard/auth/me` (OIDC) e `/memberships`
- `POST /api/v1/access-requests` e `GET /api/v1/access-requests/mine` — só Bearer, sem membership;
  o `ibge` (6 ou 7 dígitos) endereça o pedido e a resposta não diz se o município tem cadastro.
  409 `access_request_pending`, `already_member` ou `access_request_limit` (5 pendentes por conta);
  limite `ACCESS_REQUESTS_RATE_LIMIT` por IP
- `GET /api/v1/dashboard/access-requests` e `POST .../{request_id}/decision` — só `gestor` (403
  `manager_required`). Aprovar cria a membership `viewer` na mesma transação, sem sobrescrever
  outra, e grava a decisão em item de histórico, que `status=decided` lê; decisão repetida → 409
  `access_request_decided`. A transação confere que quem decide ainda é `gestor`; limite
  `ACCESS_DECISIONS_RATE_LIMIT` por IP. Motivo, nome e e-mail nunca em log
- Criar e decidir pedidos chamam o `userinfo` do emissor (`app.state.oidc_userinfo`, 3 s, sem
  repetição, só para a origem de `OIDC_ISSUER` ou `OIDC_DOMAIN`); falha grava nulo. A decisão só
  consulta depois de achar o pedido pendente
- `GET /api/v1/dashboard/serving/{dataset_name}/{document_name}` — documento de serving: só o
  pointer `current`; dataset fora de `build_source_catalog()` → 404 `dataset_unknown`; conteúdo
  ativo ausente → 503 `active_serving_unavailable`, sem fallback a versão anterior.
  `PROFILE=aws`: 200 `{url, version_id, expires_in}` com `Cache-Control: private, no-store`, sem
  `Location`; URL assinada e object key nunca em log nem `repr` (`ServingEnvelope`,
  `SignedServingGrant`)
- `GET /api/v1/dashboard/{competences,runs,sources}` — leituras do control plane e dos manifestos,
  com o entitlement e a retenção do serving (`services/dashboard_reads.py`); `private, no-store`.
  Limites dos campos: `docs/architecture/edge-and-contracts.md`
- `POST /api/v1/activate/confirm` — RFC 8628; `get_activation_gate` (OIDC +
  `MembershipAuthorizer`), 10/min, log `activation_confirmed`; 400 `user_code_expired` ou
  `user_code_invalid` (usado e desconhecido são iguais de propósito), só após a membership;
  device codes e access tokens vivem em memória do processo
- /oauth/device_authorization, /oauth/token — device flow, na raiz (o `dumpagent register` fixa
  esses paths)
- /provision/cert, /provision/cert/rotate — cert enrollment + rotation (`agent_runtime.py`: registro
  de certificados e refresh DynamoDB; sem CA → 503 `cert_authority_unavailable`)

- `/api/v1/billing/{accounts,accounts/{id}/transfer,checkout,portal,status}` + `POST
  /api/v1/billing/webhooks/stripe` — montados sempre. `disabled`:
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
  Persiste via `PublicLeadStore` (DynamoDB `PUBLIC_LEADS`), `202`,
  `422` payload inválido, `429` + `Retry-After` acima de `LEADS_RATE_LIMIT` (slowapi, chave =
  `client_ip()` em `http/ratelimit.py`: só confia em `X-Forwarded-For` quando o peer do socket
  está em `TRUSTED_PROXY_CIDRS`; caso contrário usa sempre o IP do socket — ver Gotchas),
  `503 leads_unavailable` se o armazenamento falhar.
- CORS explícito: `CORS_ALLOWED_ORIGINS` (lista separada por vírgula; `*` é ignorado).
  `CORSMiddleware` é o middleware mais externo para responder preflight antes do Auth.
  `cors_policy(os.environ)` decide em `create_app()`: só com `PROFILE=aws` e
  `AWS_PRODUCTION_POLICY=true` vale a política exata (origem `https://cnesdata.com.br`,
  GET/POST, `Authorization`/`Content-Type`/`X-Tenant-Id`, sem credentials, `max_age=600`,
  ignora `CORS_ALLOWED_ORIGINS`); flag inválida sob `PROFILE=aws` falha no boot. Fora disso,
  a lista acima com credentials.

## Objectives

- p99 das rotas de leitura < 200ms
- Zero cross-tenant leak (tenant da credencial + chaves por tenant + teste contratual)

## Limitations

- **Não executa jobs** — só orquestra (execução fica no `data_processor`)
- **Não lê Firebird/SIHD direto** — todo dado chega via `dump_agent_go`
- **Não transforma Parquet** — `PublishedReader` só lê colunas de `reconciliation/` publicado, com
  sha256 conferido; processamento fica no worker
- **Auth dividido por superfície** — dashboard usa Bearer JWT; agentes usam
  device flow + mTLS; rotas admin dev ainda usam token simples onde indicado
- **mTLS termina no Caddy** — `client_auth verify_if_given` nos vhosts `api.*`
  repassa o cert em `X-SSL-Client-Cert` (DER base64); `agent_auth.py` só aceita
  o header de `TRUSTED_PROXY_CIDRS`, revalida cadeia/serial/refresh e vincula
  o tenant. No perfil aws o lifespan sobrescreve `raw_jobs.get_edge_identity` com
  `edge_identity_from_cert` (fingerprint = SHA-256 do DER) e compõe as dependências raw.

## Requirements

**Runtime deps (apps/central_api/pyproject.toml):** `cnes-infra[national]` (traz `cnes_domain` e
os adapters aws, `auth`, `billing`, `telemetry`), `fastapi`, `uvicorn`, `httpx`, `slowapi`,
`python-multipart`, `polars`.

**Env vars:**

| Var | Obrigatória | Descrição |
|---|---|---|
| `PROFILE` | sim | `aws`; outro valor falha no boot com `profile_required` |
| `/run/config/config.json` | não (bundle da promoção) | Objeto JSON de strings aplicado ao env antes do `.env` (`cnes_infra.config.carregar_config_json`); recusa conflito com o env e chaves de credencial/endpoint (inclusive `AWS_CONFIG_FILE`/`AWS_SHARED_CREDENTIALS_FILE`) |
| `AWS_CONFIG_FILE` | sim (target `production`) | `/etc/cnesdata/aws-config` da imagem (0444): `[default]` só com `credential_process = /usr/bin/timeout 5 /usr/local/bin/cnesdata-aws-credentials /run/credentials/aws-credentials.json`. O leitor (`docker/aws_credentials.py`, stdlib, `-IS`) valida o JSON v1 que o host publica (Roles Anywhere no host) e falha fechado com `credentials_json=<código> path=`; o botocore renova na janela advisory sem restart. O compose do host não tem `environment` (bind de diretório `:ro` em `/run/credentials`) |
| `AWS_SHARED_CREDENTIALS_FILE`, `AWS_EC2_METADATA_DISABLED` | sim (target `production`) | `/dev/null` e `true`, da imagem. O `production-entrypoint` exige os cinco settings (com `PROFILE=aws` e `AWS_PRODUCTION_POLICY=true`), sai com 2 e `key=value` para chave estática, perfil, web identity, provider de container, `AWS_CREDENTIAL_FILE` ou `BOTO_CONFIG`, e roda o leitor como preflight (stdout descartado) antes do `exec` do uvicorn |
| `AWS_REGION`, `AWS_CONTROL_PLANE_TABLE`, `AWS_DATA_BUCKET`, `AWS_AUDIT_BUCKET`, `AWS_STATE_MACHINE_ARN`, `AWS_PROCESSOR_CONTAINER_NAME`, `OIDC_ISSUER`, `OIDC_AUDIENCE`, `AWS_AUDIT_RETENTION_DAYS` | sim | `AwsRuntimeSettings.from_mapping`. Com `AWS_PRODUCTION_POLICY=true` também é exigida `OIDC_DOMAIN` (sem a política, é recusada), que não está no `.env.example`; demais opcionais e política de produção em `.env.example` |
| `API_HOST`, `API_PORT` | não | Lidas por `cnes_infra.config`, mas a API não as usa: host e porta vêm do `uvicorn` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | opcional | Tracing (se OTel SDK instalado) |
| `BILLING_MODE` | não | `disabled` (default) \| `stripe` (só `PROFILE=aws`); demais `BILLING_*`/`STRIPE_*`: `.env.example` |
| `ADMIN_TOKEN` | opcional | `X-Admin-Token` das rotas admin (`http/admin_auth.py`); vazio = 503 `admin_disabled` |
| `RAW_BACKEND`, `RAW_AWS_*` | proibidas | Sob `PROFILE=aws` falham no boot (`raw_backend=forbidden`) |
| `AUTH_CA_CERT_PATH`, `AUTH_CA_KEY_PATH` | não | PEM da CA raiz; ausentes → provisionamento 503 |
| `AUTH_DEVICE_VERIFICATION_URI` | não (no boot) | URL pública de `/activate`; vazia, o device flow a devolve vazia |
| `AUTH_DEVICE_CODE_TTL` | não | seconds; device_code TTL (default 600) |
| `AUTH_ACCESS_TOKEN_TTL` | não | seconds; access_token TTL (default 300) |
| `AUTH_CERT_TTL_DAYS` | não | leaf cert validity (default 90) |
| `TRUSTED_PROXY_CIDRS` | não | CIDRs separados por vírgula confiáveis para `X-Forwarded-For` no rate limiter; default vazio = nunca confia em XFF |

## Rodar localmente

Não há execução local completa (ver `docs/development.md`). O desenvolvimento roda pelos testes:
`uv run pytest apps/central_api`. O processo sobe com
`uv run uvicorn central_api.app:create_app --factory`, mas só com as variáveis acima e recursos
AWS acessíveis; o boot já valida a state machine no Step Functions. O boot contra os emuladores
não foi verificado.

## Module Map

| Arquivo | Responsabilidade |
|---|---|
| `src/central_api/app.py` | `create_app()` factory — FastAPI + lifespan + middleware + routers |
| `src/central_api/deps.py` | `lifespan` (perfil aws), overrides de edge, serving e ativação |
| `src/central_api/agent_runtime.py`, `activation.py` | Stores de agente/leads por perfil; gate de ativação |
| `src/central_api/middleware.py` | `AuthMiddleware` (OIDC + gate de tenant) |
| `src/central_api/routes/health.py` | `/api/v1/system/health` — sem banco |
| `src/central_api/routes/readiness.py` | `/health/ready` — STS |
| `src/central_api/routes/raw_jobs.py`, `raw_manifests.py` | Rotas `/api/v1/edge/*` (jobs, objeto raw, manifesto) |
| `src/central_api/routes/raw_admin.py` | Enfileiramento admin de jobs raw |
| `src/central_api/services/` | Casos de uso: ingestão e upload raw, planejamento de runs, admissão de agente, gates de serving e billing |
| `src/central_api/http/` | O que as rotas dividem: identidade mTLS (`agent_auth.py`), token admin, rate limit, respostas OpenAPI e 422 |
| `src/central_api/routes/dashboard.py` | `/api/v1/dashboard/auth/me`, `/memberships` |
| `src/central_api/routes/access_requests.py` | Pedidos de acesso: criar, listar e decidir |
| `src/central_api/routes/serving.py` | `/api/v1/dashboard/serving/{dataset}/{doc}` — leitura pointer-only (envelope 200 com URL assinada) |
| `src/central_api/routes/dashboard_reads.py` | `/api/v1/dashboard/{competences,runs,sources}` |
| `src/central_api/services/published_reader.py` | Run vigente por competência, `RunManifest`, parquet conferido e cache LRU em bytes |
| `src/central_api/routes/oauth.py` | device flow na raiz + `activation_router` em `/api/v1` |
| `src/central_api/routes/provision.py` | cert enrollment |
| `src/central_api/routes/provision_rotate.py` | cert rotation |
| `src/central_api/routes/billing*.py`, `stripe_webhook.py` | Billing Owner API + webhook Stripe (BIL-020/021); composição em `billing_deps.install_billing` |

## Gotchas

- **Rota pública `/api/v1/public/*`** é isenta em `AuthMiddleware`; nunca exija autenticação
  nela nem exponha dados de tenant. O limiter compartilhado vive em `central_api/http/ratelimit.py`.
- **`TRUSTED_PROXY_CIDRS` vazio (default) faz o rate limiter ignorar `X-Forwarded-For` por
  completo** e usar sempre o IP do socket. Só popule com os CIDRs reais do proxy (Caddy/nginx)
  — nunca com `0.0.0.0/0` ou similar, senão qualquer chamador pode forjar XFF e contornar o
  limite (issue #235).
- **Chamada AWS nova numa rota de produção muda a policy da role da API:** o trace em moto
  (`tests/routes/test_iam_route_trace.py`) compara as chamadas com
  `tests/production/infra/_api_route_calls.json` (`UPDATE_API_ROUTE_CALLS=1` regrava), e a suíte
  nativa exige uma statement de `api_data_statements` para cada linha (apply IAM do dono).
- **`PublishedReader` não autoriza:** quem o chama aplica antes `ServingEntitlement.window()` e
  confere a retenção da publicação. O cache guarda só conteúdo imutável, nunca autorização.
- **CORS nunca com `*`**: `cors_origins()` em `app.py` descarta wildcard; cada ambiente define
  só a origem do dashboard (compose de produção). Preflight de origem desconhecida → 400.

- **Tenant vem só de credencial (#260):** `X-Tenant-Id` sozinho não define
  tenant. No dashboard, `AuthMiddleware._authorize_tenant` exige Bearer + membership antes de
  chamar `set_tenant_id()`. Nos agentes, `require_agent_cert` e `edge_identity_from_cert`
  (`http/agent_auth.py`) usam o tenant do cert mTLS. Ativação e provisionamento chamam
  `set_tenant_id()` na própria rota. Os dois helpers mTLS são `def` síncronos: rodam no
  threadpool e o ContextVar não chega ao endpoint, por isso as rotas usam `identity.tenant_id`.
  Dependência nova que precise propagar o tenant tem de ser `async`. Ver
  [ADR 0008](../../docs/adr/0008-tenant-so-pela-credencial.md), a exceção para pedidos de acesso no
  [ADR 0010](../../docs/adr/0010-dado-pessoal-so-por-rota-autenticada.md) e
  [edge-and-contracts.md](../../docs/architecture/edge-and-contracts.md).
- **Prova de adoção da credencial é contrato com o host (#473):** em produção o lifespan chama
  `configure_json_stdout("central-api")` antes de tudo e recusa subir sem `custom-process`
  renovável. Eventos JSON do logger `cnes_infra.aws.credentials`: `aws_credentials_refreshed
  key_fp=<sha256[:12]> previous_fp=<fp|none> pid=` (boot e cada geração), `aws_credentials_signed
  key_fp= service=<escopo SigV4> pid=` e `aws_credentials_refresh_failed error=`. O formato fica
  congelado em `test_credential_lifespan.py`; nenhum log leva chave, secret ou token.
