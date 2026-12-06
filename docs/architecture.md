# CnesData — Arquitetura

> Visão sistêmica do monorepo. Para contexto histórico/narrativa ver `docs/project-context.md`.
> Para roadmap ver `docs/roadmap.md`.

## Visão macro

Plataforma distribuída edge/central para reconciliação de dados de saúde
pública. Edge Agents (`dump_agent_go`) rodam próximo às fontes municipais
(CNES Firebird, SIHD, BPA-Mag Firebird 1.5 e SIA DBF), extraem Parquet raw e
publicam manifests raw pelo `central_api`. O `central_api` (FastAPI) atende os
jobs raw do edge, o dashboard, o device flow, o provisionamento mTLS e o
billing. O `data_processor` executa por fonte as etapas normalize → reconcile →
materialize e publica documentos de serving; o dashboard lê só o documento
apontado pelo pointer `current`. Regras de auditoria ficam em serviço externo.

O runtime tem exatamente dois perfis (`cnes_domain.profiles`):

| Perfil | Control plane | Objetos | Orquestração | Login do dashboard |
|---|---|---|---|---|
| `PROFILE=local` | SQLite (`state/cnesdata.sqlite3`) | filesystem (`objects/`) | loop do `data_processor` | login local (cookie HttpOnly) |
| `PROFILE=aws` | DynamoDB | S3 | Step Functions + ECS Fargate | Cognito (OIDC) |

Não há banco relacional, migrations, storage legado de objetos, BigQuery nem
Keycloak no código, no CI ou no compose local desde o MIG-014 (#280). O `apps/cnes_db_migrator` é lápide: a
imagem no-op existe só porque o contexto obrigatório `image (cnes_db_migrator)`
está no ruleset, em `release/**` e na governança do delivery.

## Data flow

1. **Edge:** `dump_agent_go` lê CNES.GDB, SIHD, BPAMAG.GDB e os DBF do SIA,
   aplica delta por fingerprint de linha (CNES/SIHD/BPA; SIA é full) e grava
   Parquet raw com SHA-256.
2. **Jobs raw:** o agente pede trabalho em `GET /api/v1/edge/jobs/next`, envia
   o objeto em `PUT /api/v1/edge/jobs/{job_id}/raw-object`, mantém o lease com
   `POST .../heartbeat` e fecha com `POST /api/v1/edge/raw-manifests`. Jobs são
   criados por `POST /api/v1/admin/raw-jobs/enqueue` (ver
   `docs/runbooks/raw-edge-jobs.md`).
3. **Objetos:** o raw fica no object store do perfil (S3 ou filesystem), com o
   tenant na chave; o manifest (`cnes_contracts.manifests.raw.RawManifest`)
   referencia cada arquivo e seu hash.
4. **Processamento:** o run de cada fonte passa por normalize, reconcile e
   materialize (`apps/data_processor/src/data_processor/pipeline/` e
   `sources/{bpa,sia,sihd}/`). O CNES nacional chega pelo contrato raw DATASUS
   (`pipeline/normalize_cnes_nacional.py`) e é reconciliado com o CNES local
   em `reconcile_cnes`.
5. **Serving:** a publicação grava a versão nova e move o pointer `current`; o
   dashboard lê `GET /api/v1/dashboard/serving/{dataset}/{document}` (stream
   no perfil local, envelope com URL assinada no aws), sem fallback para versão
   anterior.

## BPA + SIA edge flow

- **BPA-Mag:** lê FB 1.5 `BPAMAG.GDB` via o driver Go `nakagami/firebirdsql`.
  A tabela real é `S_PRD`, separada pelo Edge em BPA-C/BPA-I por `PRD_ORG`.
  Fixtures e o zip do servidor em `docs/fixtures/firebird/`; setup de CI via
  `scripts/fb156_setup.py --server` + `apps/dump_agent_go/scripts/ci/start_fb15.ps1`.
- **SIA:** lê `.DBF` (S_APA, S_BPI, S_BPIHST, S_CDN, CADMUN) via
  `LindsayBradford/go-dbf` com sanitização cp1252. O Parquet do Edge em
  `apps/data_processor/tests/fixtures/sia/edge_golden/` é o contrato verificado
  pelos dois lados.

Os plugins downstream estão em `apps/data_processor/src/data_processor/sources/`
(ver `apps/data_processor/CLAUDE.md`).

## Edge agent reliability

Current `dump_agent_go` production path includes:

- mTLS registration via `dumpagent register` and cert rotation via
  `/provision/cert/rotate`.
- Persistent bbolt outbox for `CompleteJob`/`FailJob` envelopes.
- Circuit breaker and jittered backoff around `central_api` drain.
- `dumpagent diagnose` for cert, auth dir, outbox, log dir and optional live
  probes.
- Source discovery into `%PROGRAMDATA%\dumpagent\config.yaml` with DPAPI-wrapped
  per-source Firebird secrets.
- Delta store at `%PROGRAMDATA%\dumpagent\state\delta.db`; SIA remains
  full-extract.
- HMAC-signed audit JSONL and SHA-256 integrity metadata per upload.

## Contratos entre apps

### API surface do edge

| Verb + Path | Consumidor | Descrição |
|---|---|---|
| `POST /oauth/device_authorization` | device flow init | `{device_code, user_code, verification_uri}` |
| `POST /oauth/token` | device code grant | access token ou pending/denied |
| `POST /api/v1/activate/confirm` | Bearer + user code (dashboard) | confirmação da ativação; sem rota na raiz |
| `POST /provision/cert` | CSR + registration token | certificado de cliente |
| `POST /provision/cert/rotate` | mTLS + CSR | certificado renovado |
| `GET /api/v1/edge/jobs/next` | agente | próximo job raw do tenant (204 sem trabalho) |
| `POST /api/v1/edge/jobs/{job_id}/heartbeat` | agente | renova o lease |
| `PUT /api/v1/edge/jobs/{job_id}/raw-object` | agente | upload do objeto raw |
| `POST /api/v1/edge/raw-manifests` | agente | publica o manifest raw |

Device codes e access tokens do device flow vivem em memória no processo da
API. Certificados emitidos e refresh tokens ficam no adapter do perfil (SQLite
ou DynamoDB; ver `docs/contracts/refresh-token-dynamodb.md`).

mTLS: o Caddy (`client_auth verify_if_given`) prova a posse da chave e sobrescreve
`X-SSL-Client-Cert`; o `central_api` só confia no header vindo de
`TRUSTED_PROXY_CIDRS` e revalida cadeia, serial ativo e refresh token
(`apps/central_api/src/central_api/agent_auth.py`). Tenant e agente vêm das extensões
`1.3.6.1.4.1.67386.1.{1,2}` do PEN IANA 67386, em DER UTF8String; ver
`docs/contracts/agent-certificate-oids.md`.

### Dashboard → Central

| Verb + Path | Purpose |
|---|---|
| `GET /api/v1/dashboard/auth/me` | usuário autenticado + tenants com membership |
| `GET /api/v1/dashboard/serving/{dataset}/{document}` | documento de serving do pointer `current` |
| `/api/v1/billing/*` | Billing Owner API (404 `billing_disabled` fora do modo `stripe`) |
| `POST /api/v1/public/leads` | formulário público de contato (sem auth) |

O acesso a um tenant vem só de memberships (`MEMBERSHIP` no control plane; ver
`docs/runbooks/dashboard-membership-grant.md`). Pedidos de acesso,
`/dashboard/tenants`, status/execuções de agentes e o audit log SQL foram
aposentados no MIG-014; ações do dashboard viram log estruturado. Leads
públicos ficam em SQLite (local) ou DynamoDB (aws).

## Multi-tenancy

O tenant vem só da credencial:

- **Dashboard:** Bearer (Cognito no aws, sessão local no local) +
  `X-Tenant-Id`; `require_tenant_header` relê a membership do usuário naquele
  tenant e só então chama `set_tenant_id()`.
- **Edge:** certificado mTLS; `require_agent_cert` extrai o tenant da extensão
  do certificado e chama `set_tenant_id()`.

`cnes_domain.tenant.set_tenant_id()` grava um `ContextVar`. Toda chave do
control plane (partição `TENANT#<hex(tenant)>` no DynamoDB, coluna `tenant_id` no
SQLite) e
do object store é escopada pelo tenant. `X-Tenant-Id`, corpo ou path sozinhos
nunca definem tenant. A dependência que define o tenant precisa ser `async`:
dependência sync roda no threadpool e o `ContextVar` não chega ao endpoint.

## Observabilidade

- **Logs:** structured `key=value` via `logging` stdlib (sem prose); JSON em
  stdout na política de produção do perfil aws.
- **Tracing:** OTel opcional — se `OTEL_EXPORTER_OTLP_ENDPOINT` setado,
  `cnes_infra.telemetry.init_telemetry("<service>")` exporta spans.
- **Métricas:** OTel quando ativo; métricas EMF de billing no perfil aws.
- **Health:** `GET /api/v1/system/health`.

## Deploy target

Não é Kubernetes.

- **AWS (alvo, EPIC #94):** S3 + CloudFront (frontend), Step Functions
  Standard + ECS Fargate (processamento), DynamoDB (control plane), S3 (raw e
  serving) e Cognito (OIDC). A API roda na VPS (Docker Compose,
  `deploy/compose.production.yaml`) com credencial Roles Anywhere publicada
  pelo host. A promoção é o plano delivery (`tools/cnesdata_delivery`); a
  evidência do runtime fica em `docs/production-readiness.md`.
- **Stack dev da VPS:** aposentado em 2026-12-06. Os hostnames `dev.*`,
  `api.dev.*` e `storage.dev.*` respondem 410.
- **Prod da VPS:** ainda roda a imagem legada congelada `main-bd6b730e` até o
  delivery #473 trocar a API. O passo final está no checklist do #280. Não
  despachar `deploy-main.yml` depois que o cutover chegar ao `main` (ver
  `docs/runbooks/deploy-main.md`).

Edge (on-prem): `dump_agent_go` como Windows Service (municípios) ou systemd
(servidores Linux).

Distribuição do binário do edge agent é independente dos dois perfis acima: GitHub
Releases é o registro canônico de versões (tag `dumpagent-go-v*`, notas, checksums) e
Cloudflare R2 (`releases.cnesdata.com.br`, leitura pública) é a camada primária
de download, com o GitHub Release como fallback. Workflow
`.github/workflows/dump-agent-go-release.yml`; contrato do manifesto de update em
`docs/contracts/dumpagent-update-manifest.schema.json`; corte de release, canais
(`stable`/`rc`) e rollback em `docs/runbooks/dumpagent-release.md`. O cliente de update
check / self-update no agente ainda não existe — hoje a instalação/atualização é manual
(`docs/runbooks/dumpagent-install-windows.md`).

Dockerfiles existem em cada `apps/*/Dockerfile`.

## Fixtures (git-lfs)

LFS-tracked test data:

| Path | Purpose | Size |
|---|---|---|
| `docs/fixtures/shadow-seed/` | FB 2.5 seed SQL + CNES reference Parquet for shadow-e2e | ~100KB |
| `docs/fixtures/firebird/` | Firebird 1.5.6 embedded client for BPA-Mag local tests (x86-only) | 1.6MB |

Fresh-clone setup:

```bash
git lfs pull
python scripts/fb156_setup.py   # extract FB 1.5.6 client to .cache/
```

## Docker Compose (local)

O profile `local` sobe `central-api-local`, `data-processor-local` e
`web-dashboard-local` sobre o volume nomeado `local_data` (SQLite +
filesystem). Bring-up, primeiro usuário, backup e restore:
`docs/runbooks/local-profile.md`. Os profiles de teste AWS (`aws-test`,
`floci`) servem às matrizes de adapters; ver `docs/development.md`.

```bash
docker compose --profile local up -d --build
```

## web_dashboard

`apps/web_dashboard/` — SPA Bun + React + TypeScript:

- Login OIDC (Cognito) no perfil aws e login local no perfil local.
- Página `/activate` (RFC 8628 device flow) para aprovar edge agents.
- Páginas de produto lidas do serving (`/api/v1/dashboard/serving/*`).
- Dark mode 3-state; orçamento de bundle por chunk gated em CI.

Build estático servido atrás do Caddy na VPS ou por S3 + CloudFront no alvo AWS.

## Governance — Quality Gates

Python PRs run 5 quality jobs via `.github/workflows/python-quality.yml`:

- `race` — hypothesis property-based tests on job claims, tenant context and leases.
- `memleak` — pytest-memray per-test memory limits (Linux only; skipped on Windows).
- `chaos` — fault-injection fixtures (control plane, object store, HTTP).
- `chaos-infra` — testcontainers-python container restart chaos (PR label `run-chaos` or nightly).
- `negative` — hypothesis-driven invalid input tests (CPF/CNS/competencia/tenant/SQL-injection).

Violations auto-apply PR labels via `scripts/flag_quality_violation.py`:

- `needs-quality-review` — race, memleak
- `needs-chaos-review` — chaos test failure (design bug)
- `needs-security-review` — negative-test failure (input handling bug)

Branch protection rules (`main` + `develop`, verified via
`gh api repos/.../rules/branches/<branch>`):
- Required status checks (ruleset `required-checks-long-lived`, both
  branches): `image (central_api)`, `image (data_processor)`,
  `image (cnes_db_migrator)`, `image (web_dashboard)` (the four Trivy
  image-scan matrix legs from `trivy.yml`), plus `sonar`, `dependencies`
  (Trivy), `config` (Trivy) and `lint-test-coverage`. Not strict (branches
  don't need to be up to date before merge). A flaky leg blocks all PRs into
  either branch; the repo owner's `RepositoryRole` bypass actor can override.
- `required_linear_history`, `non_fast_forward` (no direct force-pushes)
- PR required before merge, but with `required_approving_review_count: 0`
  and `require_code_owner_review: false` — no reviewer/CODEOWNERS approval
  is actually enforced by the ruleset today, despite `.github/CODEOWNERS`
  existing.
- `sonar`, `dependencies` and `config` used to be excluded from required
  checks because `main` carried an unaddressed Reliability/Security baseline
  (69 open issues, all counted as new code under a 30-day New Code Definition
  on a new repo). That baseline is now fixed or suppressed in-repo (see
  "Baseline de segurança" below); PR #194 confirmed `new_reliability_rating`
  and `new_security_rating` come back at `1` on PR-level analysis, and a
  throwaway negative-gate proof (PRs #197/#198, closed unmerged) confirmed a
  real regression on either rating fails the gate. `ci.yml`'s `pull_request`
  trigger had its `paths:` filter removed so `lint-test-coverage` runs
  unconditionally (a required check gated by a filter that doesn't always
  fire would leave matching PRs permanently pending) — `push` keeps the
  filter. `sonar.yml` and `trivy.yml` have no `paths:` filter on either
  trigger, so they needed no change.
- The ruleset's `conditions.ref_name.include` covers `main` and `develop`
  under one rule with no per-branch check scoping. `main`'s `ci.yml` now
  also lacks the `pull_request` `paths:` filter (carried over by the
  `develop` → `main` promotion, PR #200), so `lint-test-coverage` runs
  unconditionally on PRs against either branch.
- `sonar.yml`'s `push` trigger only runs on `main`, not `develop`: `develop`
  is a `short`-type branch in SonarCloud (not the project's main/long-lived
  branch), which has no quality gate to compute. `sonar.qualitygate.wait=true`
  polling a `short` branch's status fails with a misleading "Not authorized
  or project not found" error — a branch-type mismatch, not a token problem
  (confirmed by comparing `main`'s `push` run, type `long`, which
  authenticates and reports a real gate verdict, against `develop`'s, type
  `short`, run `35372745045`). PR-triggered analysis on `develop` (the
  actual enforcement path, before and after this becomes a required check)
  is unaffected — it authenticates and evaluates normally on both branches.
- Quality-gate labels (`needs-quality-review`, `needs-chaos-review`,
  `needs-security-review`, applied by `scripts/flag_quality_violation.py`)
  are informational — not enforced as a merge block by any ruleset rule.

Configured via GitHub rulesets (`gh api repos/.../rulesets`), not classic
branch protection.

### Baseline de segurança

Achados residuais de SonarCloud e Trivy que são falso positivo ou restrição
externa documentada (não bug real) ficam registrados como baseline
versionado, nunca silenciados por exclusão de diretório inteiro:

- **SonarCloud**: `sonar.issue.ignore.multicriteria` em
  `sonar-project.properties`, escopado por `ruleKey` + `resourceKey` (nunca
  um diretório inteiro sem regra específica). Cada entrada carrega
  justificativa + data de revisão em comentário.
- **Trivy**: `.trivyignore`, uma linha por CVE/AVD-ID com `# reason + review
  date (YYYY-MM-DD)`.

Ambos os arquivos são revisados na cadência atual (2026-12-17). Alargar
qualquer um dos dois — adicionar uma entrada nova ou ampliar o escopo de uma
existente — é mudança revisável em PR, visível em code review; não há
mecanismo para suprimir achados fora desses dois arquivos versionados.

### Trivy image scans — OS patch cache busting

`trivy.yml`, `deploy-main.yml` and `verify-production.yml` build the app
images with `cache-from/cache-to: type=gha,scope=<app>`. Because Docker keys a
`RUN` layer on its command string, the `apt-get upgrade`/`apk upgrade` layer in
each runtime `Dockerfile` would cache-hit forever and freeze at whatever OS
packages were available on first build. All three workflows pass a
`OS_PATCH_LEVEL` build-arg (`date -u +%Y-%m-%d`) into that layer's `RUN`, which
busts just that layer once per day — the expensive builder stages (`uv build`,
`bun run build`) stay cached. Same-day builds across workflows produce
byte-identical runtime layers, so the image Trivy scans matches what gets
pushed to GHCR.

### Self-hosted runners

`deploy-main.yml` runs its `deploy` job on the self-hosted runner
`runner-cnes-prod` (homelab Proxmox, labels `cnesdata` + `deploy-prod`), which
holds the SSH key to the Hostinger VPS. It triggers only on
`workflow_dispatch` for `main` — never `pull_request` — so untrusted PR code
never reaches a self-hosted runner or the deploy credential. The dev runner
left with the dev stack (2026-12-06). All other jobs (CI, quality gates,
Sonar, Trivy) stay on GitHub-hosted `ubuntu-latest`/`windows-latest`.
