# cnes_db_migrator — lápide (MIG-014)

## Executive Summary

O migrator de schema foi aposentado no MIG-014 (#280), junto com o schema
Postgres legado. O app continua só como lápide: o contexto obrigatório
`image (cnes_db_migrator)` do Trivy precisa de uma imagem para varrer.

## Comportamento

- `cnes-migrate` loga `migrator_retired issue=280` e sai 0.
- Sem dependências: o wheel não puxa `cnes_infra` nem a pilha de banco legada.
- O Dockerfile constrói só este app (`uv build` + `uv pip install`).

## Gotchas

- Não reintroduza dependência de runtime aqui: `tests/test_run.py` trava o
  manifest vazio, a ausência de `COPY packages/` no Dockerfile e o import sem
  `cnes_infra` nem a pilha de banco legada.
- `deploy-main.yml` ainda constrói esta imagem e `deploy/prod/deploy.sh` roda
  `migrator`: numa promoção, a lápide sai 0 sem tocar o schema (já em head) até
  o delivery (#473) trocar a API da VPS.
- Não remova o app nem a perna da matriz do Trivy sem antes tirar o contexto
  `image (cnes_db_migrator)` do ruleset `required-checks-long-lived`, de
  `release/**` e do delivery na mesma janela; senão todo PR fica preso no check.
