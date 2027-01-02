# Edge Jobs raw (#294)

O caminho raw (`/api/v1/edge/*`) é o único protocolo do agente desde o MIG-014: o
protocolo legado `/api/v1/jobs` saiu do agente e do servidor. O upload raw passa sempre
por `central_api`; o agente não recebe chaves AWS.

## Infraestrutura AWS

Segundo o código, o raw não tem infraestrutura própria. Sob `PROFILE=aws`, a API guarda os
jobs e manifestos na tabela do control plane (`AWS_CONTROL_PLANE_TABLE`) e os objetos no
bucket de dados (`AWS_DATA_BUCKET`), em chaves `raw/{tenant}/...`. A composição está em
`central_api.composition.build_runtime` e `cnes_infra.aws.runtime.build_aws_processor_core`;
o IaC atual fica em `infra/opentofu/`. As credenciais vêm só da cadeia do provider (o
mecanismo padrão da AWS para obtê-las), e o boot recusa `RAW_BACKEND` e `RAW_AWS_*`
(`raw_backend=forbidden`).

### Fora de uso: runtime raw separado (#294)

O código desse runtime (`central_api.raw_aws_runtime`) foi removido do repositório (#874).
Só a imagem antiga da VPS, aposentada, lia `RAW_BACKEND=aws`, `RAW_DYNAMODB_TABLE`,
`RAW_S3_BUCKET`, `RAW_AWS_REGION`, `RAW_AWS_ACCESS_KEY_ID` e `RAW_AWS_SECRET_ACCESS_KEY`, e o
boot dela verificava o acesso à tabela e ao bucket.

O IaC desse runtime (`deploy/aws/raw/`, conta `836651842853`, `sa-east-1`) foi removido do
repositório (#725); o último commit que o contém é `bc7ffb07`
(`git show bc7ffb07:deploy/aws/raw/main.tf`). O merge não remove nada na AWS: a tabela, os
buckets `cnesdata-raw-*` e os usuários IAM com chave de acesso estática podem continuar existindo
sem IaC. Nada disso foi verificado na AWS. O descomissionamento é a #884.

## VPS

O stack dev da VPS foi aposentado em 2026-12-06 (`dev.*`, `api.dev.*` e
`storage.dev.*` respondem 410). A API de prod é promovida pelo Jenkins
([release.md](release.md)). Tabelas e objetos raw de `prod` devem ser preservados
para replay. Para o agente, rollback em máquina instalada é reinstalar à mão a versão
Go anterior ([dumpagent-rollback.md](dumpagent-rollback.md#voltar-para-a-versão-go-anterior));
restaurar o canal no manifesto só muda o que novas instalações baixam.

## Enqueue

A identidade do agente vem apenas do certificado mTLS validado pelo Caddy.

Criar os dez jobs com:

```bash
curl -fsS -X POST "$CENTRAL_API_URL/api/v1/admin/raw-jobs/enqueue" \
  -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H 'Idempotency-Key: smoke-2026-09' \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"354130","agent_id":"AGENT_ID","competencia":"2026-09"}'
```

Repetir a mesma chave devolve os mesmos dez IDs. A opção `sources` limita
as fontes (`CNES_LOCAL`, `SIHD`, `BPA_MAG`, `SIA_LOCAL`);
`cnes_snapshot_mode=DELTA` só altera CNES. Reutilizar a chave com outro
pedido durante 24 horas retorna 409.
Competência posterior ao mês corrente em America/Sao_Paulo retorna 422
`competencia_future`, sem criar job.

Depois de atualizar o agente para a primeira versão com o raw CNES schema 2, ou de voltar dela, o
primeiro job CNES_LOCAL da competência tem de ser `cnes_snapshot_mode=FULL`. Na atualização, um
DELTA é recusado com `SCHEMA_INCOMPATIBLE`: passo a passo em
[dumpagent-release.md](dumpagent-release.md#upgrade-para-o-raw-cnes_local-schema-2-902). Na volta,
ver [dumpagent-rollback.md](dumpagent-rollback.md#voltar-para-a-versão-go-anterior).

Os testes Go de outbox cobrem interrupções antes e depois
do upload, replay do spool, erro transitório e perda de fence.
