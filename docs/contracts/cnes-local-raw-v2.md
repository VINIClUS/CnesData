# Raw `CNES_LOCAL/CNES_VINCULO`, schema 2

Contrato do Parquet raw do CNES local com nome e tipo do estabelecimento. Leia antes de mudar o
que o `dump_agent_go` envia ou o que `normalize_cnes_local` lê. O que não aparece aqui segue a
[ingestão raw da Phase 3](../superpowers/specs/2026-09-06-cnesdata-phase3-raw-ingestion-contract.md):
opções do Parquet, chaves, manifest e privacidade.

**Estado:** o `data_processor` aceita os schemas 1 e 2. O agente ainda envia o 1; a mudança dele é
um PR próprio (EPIC #895, item B6b).

## Colunas

O FULL tem 16 colunas, nesta ordem. O DELTA tem as mesmas 16 e `_op` como a 17ª e última.

```text
CPF, CNS, NOME_PROFISSIONAL, NOME_SOCIAL, SEXO, CBO, CNES, TIPO_VINCULO, SUS,
CH_TOTAL, CH_AMBULATORIAL, CH_OUTRAS, CH_HOSPITALAR, ESTABELECIMENTO, TIPO_UNIDADE, FONTE
```

As 14 do schema 1 não mudam. As duas novas ficam entre `CH_HOSPITALAR` e `FONTE`:

| Coluna | Origem no `CNES.GDB` | Tipo no Parquet | Valor |
|---|---|---|---|
| `ESTABELECIMENTO` | `LFCES004.NOME_FANTA`, VARCHAR(60) | String, aceita nulo | nome fantasia, sem espaços nas pontas |
| `TIPO_UNIDADE` | `LFCES004.TP_UNID_ID`, VARCHAR(2) | String, aceita nulo | código do domínio `NFCES010`, como está no banco, sem espaços nas pontas e sem completar zeros |

- Valor vazio ou só com espaços vai como nulo.
- A ordenação do DELTA continua a da Phase 3, agora pela chave das 16 colunas na ordem acima.
- Nas linhas `_op = D`, as duas vão nulas, como as outras colunas fora da identidade.
- O nome do estabelecimento não é dado pessoal.
- A descrição do tipo (`NFCES010.DESCRICAO`) não é enviada.

## O que muda no agente (B6b)

A consulta `sqlProfissionais` e `CnesProfissionalRow.ToRow` já trazem `NOME_FANTA` e `TP_UNID_ID`.
Falta levar os dois ao raw:

1. `cnesRawNames` (`internal/worker/cnes_raw_row.go`): mapear `NOME_FANTA` para `ESTABELECIMENTO`
   e `TP_UNID_ID` para `TIPO_UNIDADE`, com trim e vazio virando nulo.
2. `rawColumns` (`internal/writer/delta_parquet.go`): incluir as duas como texto, na posição acima.
3. `rawProfile().FingerprintColumns` (`internal/worker/outbox_adapter.go`): incluir as duas. Sem
   isso, a troca de nome de um estabelecimento não gera `U`.
4. `rawIdentityKey` não muda. A identidade continua CPF, CNES, CBO, tipo de vínculo e SUS.
5. `schema_version` do manifest: de `"1"` para `"2"`, só em `CNES_LOCAL`. Hoje o `"1"` de
   `rawJobFromClaim` (`cmd/dumpagent/cmd_run_raw.go`) vale para todas as fontes; SIHD, BPA e SIA
   continuam em `"1"`.
6. Goldens do delta: `go test ./internal/worker -update-delta-golden`. Depois, em
   `tests/differential/test_delta_roundtrip_golden.py`, remover `_AUSENTES_NO_RAW_V1`: o raw do Go
   passa a normalizar igual às linhas do Firebird também nas duas colunas.

**Por que trocar a versão.** As colunas novas mudam o hash de todas as linhas. Com a versão
antiga, o primeiro DELTA marcaria tudo como `U`, e a normalização recusaria a cadeia
(`delta_identity_repeated`) onde houvesse identidade repetida. Com a versão nova, o `central_api`
recusa o DELTA sobre base antiga com `SCHEMA_INCOMPATIBLE` e pede um FULL.

**Na atualização do agente.** O resync não é automático. O primeiro job de cada competência depois
da atualização, ou depois de voltar à versão anterior, precisa ser enfileirado com
`cnes_snapshot_mode=FULL`; ver [raw-edge-jobs.md](../runbooks/raw-edge-jobs.md). Não há ordem
obrigatória entre agente e processor: um processor antigo ignora as colunas.

## O que o processor faz

| Etapa | Schema de saída | Regra |
|---|---|---|
| Normalização (local e nacional) | `cnes-normalized-v2` | coluna ausente ou em branco vira nulo; um DELTA com as colunas sobre um FULL sem elas é aceito |
| Reconciliação | `cnes-reconciliation-v2` | vale o valor local; nulo no local ou linha só nacional leva o nacional, se houver |
| Divergências | `cnes-divergence-v1` | as duas nunca viram divergência nem contam em `conflict_count` |
| Serving | `cnes-serving-v1` | não muda |

O raw nacional (DATASUS PF) continua com 14 colunas, então o valor nacional hoje é sempre nulo.

## Para quem lê o reconciliado

- `reconciliation/{tenant}/{competencia}/{run}/cnes.parquet` no v1 não tem as duas colunas.
  Publicação é imutável e nada é reescrito: quem lê confere se a coluna existe e trata a ausência
  como nulo. Nenhum componente valida o texto de `schema_version` das camadas normalizada e
  reconciliada.
- As colunas se repetem em cada vínculo. Numa cadeia mista, um mesmo CNES pode ter linhas com e sem
  nome; use o primeiro valor não nulo do CNES.
