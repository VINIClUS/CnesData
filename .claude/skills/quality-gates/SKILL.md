---
name: quality-gates
description: Use quando um gate de qualidade falhar (lint-test-coverage, checks.d, nightly.d, ratchet) ou antes de atualizar uma baseline em quality/baselines/.
---

# Gates de qualidade

Regras, limites e exceções estão em `docs/quality.md` e nas páginas de `docs/quality/`; aqui é só
o caminho da falha ao conserto.

## Achar o check

- Todos os rápidos: `bash scripts/quality/run_checks.sh scripts/quality/checks.d`
- A linha `quality_checks_failed dir=... checks=<nomes>` diz quais rodar de novo, um a um:
  `bash scripts/quality/checks.d/<nome>.sh` (pesados em `nightly.d/`).
- `rc=1` reprovou, `rc=2` não conseguiu decidir (config, baseline, toolchain), `rc=124` timeout.
- Fora do `checks.d` (ver `scripts/ci_python_gate.sh`): `uv run ruff check .`,
  `uv run ruff format --check .`, `uv run pyright`.

## Consertar

| Check | Conserto |
|---|---|
| `00-quality-selftest`, `45-behavior`, `50-schemathesis-smoke` | pytest: corrija o código |
| `20-import-linter` | remova o import que cruza a fronteira; não há baseline |
| `30-limits` | divida a função (> 50 linhas) ou o arquivo (> 500) |
| `32-ast-grep` | siga a `message` da regra em `quality/ast-grep/rules/` |
| `33-fitness-cycles` | desfaça a aresta nova do ciclo (`docs/quality/static-gates.md`) |
| `40-dead-code` | apague o código novo sem uso (`docs/quality.md`, "Código morto"; regras em `docs/quality/static-gates.md`) |

## Ler o ratchet

- `ratchet_regression tool= key=path::regra::símbolo baseline= current=`: piorou. Corrija.
- `ratchet_stale ...`: a baseline pode encolher (ou a chave de score é nova ou sumiu).
- `ratchet_base_regression`: em PR, cresceu contra a base do PR.
- `ratchet_config_error baseline_missing ...`: check novo sem baseline.

## Quando atualizar a baseline

- Depois de consertar legado (`stale`): rode o comando de `fix_stale="..."`, por exemplo
  `RATCHET_MODE=update bash scripts/quality/checks.d/30-limits.sh`, e versione o JSON.
- Check novo: `RATCHET_MODE=init bash scripts/quality/checks.d/<check>.sh`.
- Crescer é exceção (ex.: renomear ou mover legado): `RATCHET_ACCEPT_REGRESSION=1` junto do
  `update`, mais a linha em `quality/accepted-regressions.txt` e a justificativa no PR
  (`docs/quality.md`, "Crescimento em PR"). Nunca edite o JSON à mão nem use para passar código novo.
