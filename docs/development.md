# CnesData — Development

Esta página reúne o preparo do ambiente local e os comandos de verificação, próximos do que o CI
(a integração contínua, no GitHub Actions) executa. Leia ao configurar a máquina e antes de abrir
um PR. O que cada gate (verificação que reprova a mudança) garante está em
[quality.md](quality.md).

## Toolchain

| Tool | Version / source |
|---|---|
| Python | 3.13 |
| Python package manager | `uv` |
| Go | 1.26 |
| Frontend runtime | Bun 1.3 |
| AWS emulators | DynamoDB Local, LocalStack and Floci via Docker Compose |

Instale as dependências e crie o `.env` (sem ele, testes de configuração falham). O extra `national`
compila código nativo; requer Rust e compilador C ([README](../README.md#desenvolvimento-local)).

```bash
uv sync --locked --all-packages
cp .env.example .env
```

Para os arquivos de fixture do Firebird, rode:

```bash
git lfs pull
uv run python scripts/fb156_setup.py
```

## Local Stack

Há um único perfil de runtime, `PROFILE=aws` (DynamoDB, S3, Step Functions, Cognito); o perfil
`local` (SQLite + filesystem) foi aposentado. Não há banco relacional, object storage legado,
BigQuery nem Keycloak. Também não há como subir a stack completa: o desenvolvimento roda por
testes, com moto (biblioteca que simula a AWS) e os perfis de emulador `aws-test` e `floci`.

`--profile aws-test` (DynamoDB Local + LocalStack, usado por `scripts/ci_phase2_adapters.sh` e
pela matriz de adapters AWS) não precisa de licença.

`--profile floci` roda o emulador Floci, com versão fixada (MIT, sem arquivo de licença), só em
`127.0.0.1:4577`, para a suíte PROD-013 de Cognito/DynamoDB/S3 Object Lock/IAM (marcador
`floci`, fora da suíte rápida com `not floci`):

```bash
docker compose --profile floci up -d --wait floci
FLOCI_ENDPOINT_URL=http://127.0.0.1:4577 uv run --no-build pytest -rs -m floci tests/integration/floci
docker compose --profile floci down -v
```

Regras de isolamento, o procedimento de conferência na AWS real e a matriz de divergências:
[floci-and-aws-capability.md](runbooks/floci-and-aws-capability.md).

## Contract Generation

O documento OpenAPI da central API e os JSON Schemas do Pydantic são artefatos gerados.
Regenere-os depois de mudar rotas ou contratos:

```bash
uv run python scripts/gen_openapi.py
uv run python scripts/gen_contracts.py
```

O CI (`scripts/ci_python_gate.sh`) falha se `docs/contracts/openapi.json` ou
`docs/contracts/schemas/` divergirem do que esses scripts geram.

O cliente TypeScript do dashboard, `apps/web_dashboard/src/api/generated.ts`, é ignorado pelo git.
O CI só o regenera a partir do OpenAPI: o `git diff --exit-code` de `web-dashboard.yml` nunca falha
para ele. Para gerar localmente, use `bun run codegen` (ver [Web Dashboard](#web-dashboard)).

## Python Verification

Ruff e pyright são gates do CI (`scripts/ci_python_gate.sh`). O pyright lê `[tool.pyright]` do
`pyproject.toml` (strict em `packages/*/src` e `apps/*/src`, standard em testes e `scripts/`).
O `ty`, ainda em pré-lançamento, é uma segunda opinião mais rápida e não bloqueia o CI.

```bash
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run ty check
```

Hooks de git (`.pre-commit-config.yaml`: ruff e pyright no commit; `ty` só sob demanda):

```bash
uv run pre-commit install
uv run pre-commit run --all-files
uv run pre-commit run ty --hook-stage manual --all-files
```

Testes com cobertura, primeiro os pacotes centrais e depois os apps:

```bash
uv run pytest \
  packages/cnes_domain packages/cnes_infra \
  -m "not e2e and not stress and not soak and not spike" \
  --cov --cov-config=pyproject.toml \
  --cov-report=term-missing
uv run pytest \
  apps/ \
  -m "not integration and not e2e and not stress and not soak and not spike and not windows_only" \
  --cov --cov-config=.coveragerc \
  --cov-report=term-missing
```

Suítes de qualidade (demais checks e ratchet em [quality.md](quality.md#comandos)):

```bash
uv run pytest tests/property/ -m race --hypothesis-show-statistics -v
uv run pytest tests/chaos/ -m "chaos and not chaos_infra" -v
uv run pytest tests/negative/ -m negative -v
```

Suíte nativa do OpenTofu e gate de aceite da infraestrutura, que não altera nada
(`tests/production/infra`; job `opentofu-native` em `.github/workflows/infra-native.yml`).
Precisa de `tofu` (o CI fixa 1.13.2), `trivy` 0.74.0 e `conftest` 0.71.1 no `PATH`; com
`CI=true`, ferramenta ausente é falha, não skip. Para o `conftest`, baixe o tarball da release,
confira com o `checksums.txt` (o CI fixa o sha256) e extraia só o binário em `~/.local/bin`.
O passo a passo, o comando `conftest test` (exige `--ignore rejected`), o job e a matriz de checks
de capacidade estão em [infrastructure-plan.md](runbooks/infrastructure-plan.md).
`PROCESSING_SOURCE_BINDINGS` fixa por sha256 os fontes de processamento: rode de novo o
`bind_processing_sources.py` depois de editar qualquer `*.py` em `apps/data_processor/src` ou
`packages/cnes_{contracts,domain,infra}/src`.

```bash
export TF_PLUGIN_CACHE_DIR=~/.cache/tofu-plugins
export PROCESSING_SOURCE_BINDINGS=/tmp/processing-source-bindings.json
mkdir -p "$TF_PLUGIN_CACHE_DIR"
TF_DATA_DIR=/tmp/tofu-warm \
  tofu -chdir=infra/opentofu/env/prod init -backend=false -input=false -lockfile=readonly
uv run python -I tests/production/infra/bind_processing_sources.py "${PROCESSING_SOURCE_BINDINGS}"
CI=true uv run pytest tests/production/infra -q
```

## Go Edge Agent

```bash
cd apps/dump_agent_go
make install-tools
make lint
make test
make build-linux
make build-windows
```

Quando o agente ou suas entradas mudam, o check obrigatório do PR roda
`bash scripts/ci_go_gate.sh gate` (na raiz, com golangci-lint 2.14.0). Em 2026-12-23,
`dump-agent-go.yml` estava desativado: a cobertura mínima de 65% e as integrações só rodam no GitHub
se ele for [religado](quality/governance.md#workflows-python-além-do-ciyml). Para rodar local:

```bash
go test -race -count=1 -coverprofile=coverage.out ./...
grep -v -E "internal/apiclient/generated\.go|cmd/|internal/service/|_windows\.go:" \
  coverage.out > coverage.filtered.out
go tool cover -func=coverage.filtered.out | tail -1
```

Só com o workflow ativo, estas labels ligam a integração no PR (push e agenda dispensam label):

| Label | Efeito |
|---|---|
| `run-windows-integration` | Roda a integração do Firebird no Windows |
| `run-integration` | Roda a integração do SIA no Linux |

Release: job Jenkins `cnesdata-edge/dumpagent` (`Jenkinsfile.dumpagent`, `deploy/ci/dumpagent.sh`).
Corte, dry-run, canais e rollback: [dumpagent-release.md](runbooks/dumpagent-release.md).

## Web Dashboard

```bash
cd apps/web_dashboard
bun install
bun run codegen
bun run lint
bun run format:check
bun run typecheck
bun run test --coverage
bunx playwright install --with-deps chromium  # só na primeira vez ou em versão nova
bun run e2e
bun run build
bun run bundle:check
```

## Performance Suites

Limites e interpretação, inclusive quais tiers têm testes: [perf-testing.md](perf-testing.md).

```bash
uv run pytest tests/perf/micro -m perf_micro --benchmark-only
```

Actionlint, usado no CI e localmente (Linux amd64): **1.7.7**, arquivo
`actionlint_1.7.7_linux_amd64.tar.gz`, SHA256
`023070a287cd8cccd71515fedc843f1985bf96c436b7effaecce67290e7e0757`.
Baixe de `https://github.com/rhysd/actionlint/releases/download/v1.7.7/`, verifique com
`sha256sum -c` antes de extrair e ponha o binário no `PATH`. O job `workflow-lint` de
`.github/workflows/ci.yml` roda `actionlint .github/workflows/production-runtime.yml`.
