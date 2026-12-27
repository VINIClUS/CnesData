# dump_agent_go — Edge Agent (Go implementation)

## Executive Summary

Port Go do `dump_agent` Python (migração COMPLETE). Roda no edge (Firebird
CNES/SIHD/BPA + DBF SIA) extraindo Parquet delta e enviando o raw ao
`central_api` (`/api/v1/edge/*`). mTLS por padrão via `dumpagent register`. Histórico
de fases: `CHANGELOG.md` (não autoritativo).

## Role

Edge Agent. Binário estático Windows amd64 (alvo primário) + Linux amd64
(dev/CI). Faz claim de jobs raw em `/api/v1/edge/jobs/next`, extrai, envia o
Parquet e confirma o manifesto pelo outbox; panic recovery sandboxed.

## Layout

- `cmd/dumpagent/` — entrypoint + subcommands (`run`, `register`,
  `discover`, `set-secret`, `diagnose`, `audit verify`, `install`, `uninstall [--purge]`,
  `version`; `service` é interno, chamado pelo SCM do Windows)
- `internal/obs/` — SafeRun, SafeGo, WithBackoff, classify, slog, Event Log
- `internal/platform/` — Win32/POSIX boundary (build tags)
- `internal/fbdriver/` — DSN builder sobre `database/sql`
- `internal/extractor/` — CNES (3-query+merge), SIHD, BPA (`bpa.go`,
  FB 1.5), SIA (`sia.go`, DBF)
- `internal/delta/` — SHA-256 row-fingerprint delta (types/profiles/
  fingerprint/compute/store/writer); identidade e hash cifrados (`identity.go`), migração do
  estado legado em claro (`migrate.go`)
- `internal/auth/` — mTLS cert lifecycle: CA pin, rotation (`rotate.go`)
- `internal/queue/` — bbolt outbox de manifests raw
- `internal/breaker/` — circuit breaker de claim, upload e manifesto raw (heartbeat fora)
- `internal/writer/` — Parquet+gzip streaming via io.Pipe
- `internal/upload/` — HTTP PUT streaming
- `internal/rawclient/` — claim, heartbeat e manifests `/api/v1/edge/*`
- `internal/apiclient/` — gerado via oapi-codegen
- `internal/worker/` — JobExecutor (raw + delta), RawDrainer, Consumer/JobAPIClient
  (interface sem implementação de produção desde o MIG-014)

Visão geral do agente:
[edge-and-contracts.md](../../docs/architecture/edge-and-contracts.md).

## Build

`make build-windows VERSION=v0.1.0` → `dist/dumpagent.exe` (cross-compile de
Linux se driver pure-Go). `VERSION` fica em `main.Version` via `-X`; default
é `git describe --tags --match 'dumpagent-go-v*'` (cai para `dev` sem tag
correspondente — nunca string vazia). Sem `VERSION`, todo build local
reporta `dev`.

## Release

GitHub Releases é o registro de versões; Cloudflare R2 é a distribuição
primária (fallback: asset do Release). Tag `dumpagent-go-v<versão>` dispara
o job Jenkins `cnesdata-edge/dumpagent` (`Jenkinsfile.dumpagent`). Contrato do manifesto de
update: `docs/contracts/dumpagent-update-manifest.schema.json`. Corte de
release, canais `stable`/`rc`, dry-run e rollback:
`docs/runbooks/dumpagent-release.md`. `min_supported_version` do manifesto
vem de `MIN_SUPPORTED_VERSION` (arquivo versionado, bump manual em PR).
Notas de release são geradas pelo GitHub (`generate_release_notes`,
títulos de PR); `CHANGELOG.md` continua não-autoritativo. Cliente de update
check / self-update no agente ainda não existe (roadmap `Next`).

## Test

- `make test` — unit (mocks). `make test-e2e` — smoke com stub API + FB fake.
- Coverage gate: 65% on filtered set (excludes `generated.go`, `cmd/`,
  `internal/service/`, `*_windows.go`).
- Quem aplica o piso de 65% é o release do Jenkins (`deploy/ci/dumpagent.sh`). O gate Go do
  `ci.yml` (`scripts/ci_go_gate.sh gate`: lint, vet, build Windows, testes) não mede cobertura.
- `.github/workflows/sonar.yml` (check `sonar`, passo "Go coverage") coleta cobertura Go no PR,
  sem aplicar o piso de 65%.
- `.github/workflows/dump-agent-go.yml` está desativado (`disabled_manually`, 2026-12-23). Os
  labels e a agenda noturna abaixo só valem se ele for religado; ver
  `docs/quality/governance.md#workflows-python-além-do-ciyml`.
- Reproduce:
  ```bash
  go test -race -count=1 -coverprofile=coverage.out ./...
  grep -v -E "internal/apiclient/generated\.go|cmd/|internal/service/|_windows\.go:" \
    coverage.out > coverage.filtered.out
  go tool cover -func=coverage.filtered.out | tail -1    # gate >= 65%
  ```
- CI label vocab:
  - `run-windows-integration` → runs `integration-windows` (FB 2.5 service
    runs both CNES/SIHD and BPA fixtures via isql). Windows-latest runner.
  - `run-integration` → runs `sia-integration` (Linux, DBF fixtures).
  - Nightly schedule at `30 2 * * *` UTC runs both regardless of label.
- Full layout + filter regex: `apps/dump_agent_go/test/README.md`.

## Limitations

- **Nunca acessa storage central diretamente** — lê Firebird/DBF/GDB local e
  envia o raw pelo `central_api`; control plane e object store são
  responsabilidade exclusiva do `central_api` / `data_processor`.

## Gotchas

- Bug Firebird -501: `LFCES021 ↔ LFCES060` 1-query retorna NULLs silenciosos.
  Workaround = 3 queries + merge em Go por `SEQ_EQUIPE[:4]`. **NÃO** simplificar.
- Encoding WIN1252 sujo em bancos CNES legados → UTF-8 sanitize obrigatório
  antes de serializar Parquet (ver `internal/extractor/sanitize.go`).
- Clock drift: NTP pré-flight em boot (ver `internal/platform/ntp_check.go`).
  Skew de 60 min ou mais → exit(1).
- Panic recovery: TODO spawn de goroutine passa por `SafeGo`/`SafeRun`. Nunca
  `go func()...()` direto em código de produção.
- **Protocolo raw é o único** (MIG-014): o cliente legado `/api/v1/jobs`,
  `AGENT_RAW_MODE`, `--raw`, `DUMP_SHADOW_MODE` e o drain legado foram removidos. Envelopes
  antigos (`complete`/`fail`) ainda no outbox são descartados pelo
  `RawDrainer` com o evento `outbox_legacy_envelope_discarded`.
- **mTLS por padrão:** `dumpagent register` provisiona o cert; sem cert
  registrado, `AGENT_ALLOW_INSECURE=true` é o único fallback (fail-closed
  por padrão). `internal/auth/rotate.go` renova em background quando resta
  menos de 1/3 da validade. Verificação do cert do *servidor* usa o trust
  store da plataforma por padrão; `register --ca-pin <arquivo>` (CA privada,
  dev/staging) persiste o pin em `authDir/ca_pin.pem`, e `run` o lê de volta
  — `--force` sem `--ca-pin` remove um pin persistido de um registro
  anterior.
- **BPA (`--bpa-gdb`/`BPA_GDB_PATH`) requer FB 1.5 x86 no runtime** — driver
  nakagami/firebirdsql. Produção fica em `S_PRD` (não `BPA_*_LINHAS`);
  `PRD_ORG='BPI'` → BPA_I, todo o resto → BPA_C (extração total, nunca filtrar
  por origem); ver `docs/data-dictionary-bpa.md`.
- **SIA (`--sia-dir`/`SIA_DIR`) lê DBF** via LindsayBradford/go-dbf (cp1252),
  só os arquivos dos subtipos pedidos. APA = `S_PRD` com `PRD_APANUM` + join
  `S_APA` por `(APA_NUM, APA_CMP)`; SIGTAP = `S_PA` da competência (nunca
  `S_CDN`). Campo ausente → `sia_field_missing`; `S_PRD`/`S_BPI` só têm linhas
  entre importação e fechamento. Golden do contrato:
  `go test ./internal/writer -update-sia-golden`. Ver `docs/data-dictionary-sia.md`.
- **Raw manifests (`/api/v1/edge/*`):** matriz `(source_type, file_subtype)` única em
  `internal/manifest/raw_pairs.go` — CNES_LOCAL/CNES_VINCULO, SIHD/{SIHD_INTERNACAO,
  SIHD_PROC_AIH}, BPA_MAG/{BPA_C, BPA_I}, SIA_LOCAL/{SIA_APA, SIA_BPI, SIA_BPIHST,
  DIM_SIGTAP, DIM_MUNICIPIO}. `JobExecutor.RunRawSource` aceita subconjuntos válidos
  de uma fonte e competência, sem subtipos duplicados. Fora do CNES é **FULL-only**
  (`raw_snapshot_mode=unsupported`), extraído por `RawPayload`
  (`NewRawPayloadExtractor`): SIHD = `TB_HAIH`/`TB_HPA` cru `AH_*`/`PA_*` em Parquet
  puro; BPA/SIA = mesmos bytes gzip do legado. Slot vazio e `S_BPIHST.DBF` ausente →
  Parquet zero-row; demais DBFs ausentes falham. Chave delta store: CNES mantém
  `cnes/profissionais`, demais `lower(source)/lower(subtype)`.
  Lease (`worker.RawLease`): heartbeat de cada job até o envelope ficar terminal ou sumir
  (`SettleRaw`), a cada 1/3 do `lease_until` restante (piso 5 s, teto 60 s contra
  relógio atrasado); 409 de lease (`job_fence_rejected`/`job_owner_lost`/
  `job_lease_expired`/`job_not_leased`) ou 404 cancela o contexto do job.
  Ver `docs/runbooks/raw-edge-jobs.md`.
- **Audit trail HMAC-JSONL:** `%PROGRAMDATA%\CnesAgent\audit\events-*.jsonl`,
  lifecycle extracted→uploaded→committed/aborted, uma vez por envelope do outbox
  (bucket `raw_audit_stage`). Falha de escrita só loga e não retém a entrega.
  Verificar com `dumpagent audit verify <path>` em shell elevado (ACL SYSTEM/
  Administrators) e com o mesmo `AGENT_APPDATA_DIR` do service; `verify` não cria chave.
- **Circuit breaker:** 5 falhas seguidas (rede, 5xx, 429) abrem por ~1 min; 4xx e
  cancelamento não contam; do upload só erro de rede conta. Aberto, o envelope fica no outbox e o drain não conta como
  falha do `SettleRaw`.
