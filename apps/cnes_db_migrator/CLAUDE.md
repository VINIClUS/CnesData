# cnes_db_migrator — lápide (MIG-014)

## Executive Summary

O migrator Alembic foi aposentado no MIG-014 (#280), junto com o schema
Postgres legado. O app continua só como lápide: o contexto obrigatório
`image (cnes_db_migrator)` do Trivy precisa de uma imagem para varrer.

## Comportamento

- `cnes-migrate` loga `migrator_retired issue=280` e sai 0.
- Sem dependências: o wheel não puxa `cnes_infra`, Alembic nem SQLAlchemy.
- O Dockerfile constrói só este app (`uv build` + `uv pip install`).

## Gotchas

- Não reintroduza dependência de runtime aqui: `tests/test_run.py` trava o
  manifest vazio, a ausência de `COPY packages/` no Dockerfile e o import sem
  `alembic`/`sqlalchemy`/`cnes_infra`.
- `deploy-main.yml` ainda constrói esta imagem e `deploy/prod/deploy.sh` roda
  `migrator`: numa promoção, a lápide sai 0 sem tocar o schema (já em head) até
  o delivery (#473) trocar a API da VPS.
