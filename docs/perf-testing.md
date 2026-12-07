# Testes de Performance — guia operacional

## Estado (MIG-014, 2026-12-06)

Só o tier `micro/` tem testes: `test_circuit_breaker_bench.py` e
`test_transformer_bench.py`. Os benches de upsert e o pipeline macro saíram com o
banco relacional no MIG-014. `macro/` está vazio; `stress/`, `soak/` e `spike/` guardam
só o `_harness.py` (rampa síncrona, p99 e error_rate), sem cenário. Nenhum workflow roda
`tests/perf` hoje; rode localmente.

## Tiers

| Tier | Alvo | Runtime típico | Testes |
|---|---|---|---|
| micro | função isolada | <10ms/iter | circuit breaker, transformer |
| macro | pipeline end-to-end | 10-60s/cenário | nenhum |
| stress | rampa até break-point | ~15 min | só harness |
| soak | 30 min carga constante | 30-60 min | só harness |
| spike | baseline → burst → recovery | ~20 min | só harness |

## Rodar local

```bash
uv run pytest tests/perf/micro -m perf_micro --benchmark-only
```

## Comparar com baseline

```bash
uv run pytest tests/perf/micro --benchmark-only --benchmark-json=new_baseline.json
uv run python scripts/perf_compare.py --current new_baseline.json --baseline <anterior>.json
```

Não há baseline versionado; `scripts/perf_compare.py` compara dois JSONs do
pytest-benchmark e acusa regressão acima de 20%.

## Métricas dos harnesses

- **Micro:** mean, median, p99 (pytest-benchmark)
- **Stress:** RPS de break-point (primeira rampa com p99 > 1s ou error_rate > 1%)
- **Soak:** slope linear de RSS em MB/min (falha acima de 1 MB/min em 30 min)
- **Spike:** recovery_p99 / pre_spike_p99 (alvo ≤ 1.1)

## Fixture Firebird de perf

O profile `perf` do `docker-compose.yml` sobe só `firebird_perf` (porta 3051), usado
por `scripts/seed_firebird_fixture.py`:

```bash
docker compose --profile perf up -d firebird_perf
uv run python scripts/seed_firebird_fixture.py --port 3051 --n-profs 100000
docker compose --profile perf down -v firebird_perf
```
