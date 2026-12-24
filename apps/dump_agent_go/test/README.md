# dump_agent_go — Test layout

## Layers

| Layer | Location | How to run |
|---|---|---|
| Unit (whitebox + blackbox) | `internal/<pkg>/*_test.go` | `go test ./internal/...` |
| Fuzz | `internal/<pkg>/*_fuzz_test.go` | `go test -fuzz=Fuzz -fuzztime=30s ./internal/<pkg>/` |
| Bench | `internal/<pkg>/*_bench_test.go` | `go test -bench=. -benchmem ./internal/<pkg>/` |
| Integration | `test/integration/*_test.go` | `go test -tags=integration ./test/integration/` |
| E2E | `test/e2e/*_test.go` | `go test -tags=e2e ./test/e2e/` |

Default `go test ./...` runs unit only (integration + e2e gated by build
tags).

## CI labels (PR-level triggers)

`dump-agent-go.yml` is disabled (`disabled_manually`, checked 2026-12-23): the labels and the
nightly schedule below only apply if it is re-enabled.

| Label | Jobs activated |
|---|---|
| `run-windows-integration` | `integration-windows` (Firebird 2.5; CNES, SIHD and BPA fixtures) |
| `run-integration` | `sia-integration` (Linux, DBF fixtures) |

The nightly schedule (`30 2 * * *` UTC) would run both integration jobs regardless of label
state.

Applying a label on an open PR would trigger a re-run via
`on.pull_request.types: [opened, synchronize, reopened, labeled]` (added
in PR #50).

## Coverage gate

65% minimum on the filtered set, enforced by the Jenkins release (`deploy/ci/dumpagent.sh`).
The PR check (`scripts/ci_go_gate.sh`) does not measure coverage; for `dump-agent-go.yml`, see
the section above.

Local reproduction:

```bash
go test -race -count=1 -coverprofile=coverage.out ./...
grep -v -E "internal/apiclient/generated\.go|cmd/|internal/service/|_windows\.go:" \
  coverage.out > coverage.filtered.out
go tool cover -func=coverage.filtered.out | tail -1
```

Filter exclusions:
- `internal/apiclient/generated.go` — oapi-codegen output.
- `cmd/` — all entrypoints (main packages, not covered by unit tests).
- `internal/service/` — Windows service wrapper (platform-specific).
- `*_windows.go` — `//go:build windows`-tagged files; cannot run on Linux CI.

## `export_test.go` pattern

Package-private symbols exposed to black-box `*_test` packages via
`var Export = private` declarations in `<pkg>/export_test.go`. The
`_test.go` suffix scopes the exports to test builds only — they do NOT
leak into the production API. See `internal/worker/export_test.go` for
the canonical example.
