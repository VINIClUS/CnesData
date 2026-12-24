# CnesData

Plataforma distribuida para ingestao, reconciliacao e publicacao de dados
publicos de saude municipal, com isolamento por tenant.

O piloto atual e Presidente Epitacio/SP. O tenant vem so da credencial (Bearer
com membership ou certificado mTLS do agente) e e fixado por `ContextVar`
(`cnes_domain.tenant.set_tenant_id()`).

O dashboard e usado por usuarios do municipio com acesso (membership) nos papeis
`gestor` e `viewer`. Eles veem os dados do proprio municipio.

## Arquitetura Atual

O repositorio e um monorepo com pacotes compartilhados e apps implantaveis. O
runtime tem um unico perfil, `PROFILE=aws` (DynamoDB, S3, Step Functions e
Cognito); o perfil `local` (SQLite + filesystem) foi aposentado.

| Path | Tipo | Responsabilidade |
|---|---|---|
| `packages/cnes_contracts/` | Biblioteca | Contratos Pydantic, Protocols e JSON Schema |
| `packages/cnes_domain/` | Biblioteca | Ports, modelos, pipeline primitives, tenant context |
| `packages/cnes_infra/` | Biblioteca | Adapters AWS, auth, billing, ingestion clients, telemetry |
| `apps/dump_agent_go/` | Edge agent | Extrai CNES, SIHD, BPA e SIA no ambiente municipal |
| `apps/central_api/` | FastAPI | Jobs raw do edge, dashboard/serving, device flow e provisionamento |
| `apps/data_processor/` | Worker | Normaliza, reconcilia e materializa documentos de serving |
| `apps/billing_worker/` | CLI agendado | Ciclos de billing Stripe |
| `apps/web_dashboard/` | SPA | Dashboard Bun, React, OIDC, ativacao de agentes e serving |

Fluxo operacional:

1. `dump_agent_go` descobre fontes locais, extrai dados e gera Parquet raw.
2. O agente envia manifest raw e artefatos via `central_api` (`/api/v1/edge/*`).
3. Artefatos ficam no object store (S3) com SHA-256.
4. `data_processor` executa normalize, reconcile e materialize por fonte.
5. O dashboard le o documento de serving apontado por `current`.
6. Regras de auditoria rodam fora deste repo.

## Fontes Ativas

| Fonte | Edge | Downstream |
|---|---|---|
| CNES local | Firebird municipal via `dump_agent_go` | Serving CNES |
| CNES nacional | Contrato raw DATASUS (`normalize_cnes_nacional`); codigo pronto, ingestao ainda nao ligada | Serving CNES |
| SIHD | Base hospitalar local | Serving hospitalar |
| BPA-Mag | Firebird 1.5 `BPAMAG.GDB` | Producao ambulatorial |
| SIA | Arquivos DBF DATASUS | Producao ambulatorial e dimensoes |

## API

Nao ha fluxo documentado para subir o `central_api` localmente. Para consultar a API sem
servidor, use o OpenAPI versionado. Segundo o codigo, o app serve tambem as rotas padrao do
FastAPI (porta padrao 8000):

| Recurso | Caminho |
|---|---|
| Swagger UI | `/docs` |
| ReDoc | `/redoc` |
| OpenAPI runtime | `/openapi.json` |
| OpenAPI versionado (verificado no CI) | `docs/contracts/openapi.json` |

Regenerar o contrato versionado:

```bash
uv run python scripts/gen_openapi.py
```

## Desenvolvimento Local

Pre-requisitos:

- Python 3.13 e `uv`
- Rust (`cargo` e `rustc`) e compilador C (`gcc` no Linux) para compilar o extra `national`
- Docker e Docker Compose
- Go 1.26 para `apps/dump_agent_go`
- Bun 1.3 para `apps/web_dashboard`
- Git LFS para os fixtures Firebird

Instalar as dependencias e criar a configuracao local:

```bash
uv sync --locked --all-packages
cp .env.example .env
```

Nao ha bring-up local da stack completa: o desenvolvimento roda por testes com
moto e os emuladores `aws-test`/`floci` (ver `docs/development.md`).

## Testes e Qualidade

Comandos rapidos sem Docker:

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest --ignore=tests/production/infra -m "not integration and not e2e and not stress and not soak and not spike and not windows_only and not s3_integration and not dynamodb_local and not floci" -q
```

Go edge agent:

```bash
cd apps/dump_agent_go
go test -race -count=1 -coverprofile=coverage.out ./...
```

Dashboard:

```bash
cd apps/web_dashboard
bun install
bun run codegen
bun run typecheck
bun run test
bun run build
```

## Documentacao

Indice da documentacao: [docs/README.md](docs/README.md).

Tabela de roteamento de docs (arquitetura, dicionarios de dados, perf,
runbooks): secao `<resources>` em `CLAUDE.md`. Nao duplicada aqui para as
duas nao ficarem dessincronizadas.

## Variaveis Minimas

Ver `.env.example` (fonte unica — nao duplicar valores aqui nem em
`CLAUDE.md`). Credenciais de Firebird, AWS, OIDC e certificados ficam nos
apps ou no ambiente de deploy. Nao hardcode caminhos ou segredos no codigo.
