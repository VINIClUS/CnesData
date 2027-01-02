# Raw `CNES_LOCAL/CNES_VINCULO`, schema 2

Contrato do Parquet raw do CNES local com nome e tipo do estabelecimento. Leia antes de mudar o
que o `dump_agent_go` envia ou o que `normalize_cnes_local` lê. O que não aparece aqui segue a
[ingestão raw da Phase 3](../superpowers/specs/2026-09-06-cnesdata-phase3-raw-ingestion-contract.md):
opções do Parquet, chaves, manifest e privacidade.

**Estado:** o agente envia o schema 2 a partir da primeira versão com o item B6b (EPIC #895). O
`data_processor` aceita os schemas 1 e 2; as versões anteriores do agente continuam no 1.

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

## Onde está no agente

1. `CnesRawRow` (`internal/worker/cnes_raw_row.go`) leva `NOME_FANTA` para `ESTABELECIMENTO` e
   `TP_UNID_ID` para `TIPO_UNIDADE`, com trim e vazio virando nulo.
2. `rawColumns` (`internal/writer/delta_parquet.go`) fixa a ordem e os tipos acima.
3. `rawProfile().FingerprintColumns` (`internal/worker/outbox_adapter.go`) inclui as duas: a troca
   de nome ou de tipo de um estabelecimento gera `U` em cada vínculo dele.
4. `rawIdentityKey` é a mesma do schema 1: CPF, CNES, CBO, tipo de vínculo e SUS.
5. `schema_version` do manifest é `"2"` só em `CNES_LOCAL` (`rawJobFromClaim`,
   `cmd/dumpagent/cmd_run_raw.go`); SIHD, BPA e SIA continuam em `"1"`.
6. O golden do delta (`go test ./internal/worker -update-delta-golden`) é lido por
   `tests/differential/test_delta_roundtrip_golden.py`: o raw do Go normaliza igual às linhas do
   Firebird, inclusive nas duas colunas.

Um envelope que a versão anterior deixou no outbox sai como foi gravado: 14 colunas e
`schema_version` `"1"`.

**Limite: identidade repetida.** Se duas ou mais linhas têm a mesma identidade, renomear ou retipar
o estabelecimento gera um DELTA que a normalização recusa com `delta_identity_repeated`. A recusa não
chega ao agente: a competência só volta com um FULL manual (ver o sintoma em
[dumpagent-release.md](../runbooks/dumpagent-release.md#upgrade-de-agentes-que-rodaram-a-dumpagent-go-v013-rc1-764)).
Nada errado é publicado. O limite já valia para qualquer mudança nessas linhas; a correção de fundo
no agente é a #929.

**Por que trocar a versão.** As colunas novas mudam o hash de todas as linhas. Com a versão
antiga, o primeiro DELTA marcaria tudo como `U`, e a normalização recusaria a cadeia
(`delta_identity_repeated`) onde houvesse identidade repetida. Com a versão nova, o `central_api`
recusa o DELTA sobre base antiga com `SCHEMA_INCOMPATIBLE` e pede um FULL.

**Na atualização do agente.** O resync não é automático. O primeiro job de cada competência depois
da atualização, ou depois de voltar à versão anterior, precisa ser enfileirado com
`cnes_snapshot_mode=FULL`; ver
[dumpagent-release.md](../runbooks/dumpagent-release.md#upgrade-para-o-raw-cnes_local-schema-2-902).
Não há ordem obrigatória entre agente e processor: um processor antigo ignora as colunas.

## O que o processor faz

| Etapa | Schema de saída | Regra |
|---|---|---|
| Normalização (local e nacional) | `cnes-normalized-v2` | coluna ausente ou em branco vira nulo; um DELTA com as colunas sobre um FULL sem elas é aceito; nomes da pessoa na [forma única](#nomes-da-pessoa) |
| Reconciliação | `cnes-reconciliation-v3` | vale o valor local; nulo no local ou linha só nacional leva o nacional, se houver; registra os [campos de uma fonte só](#campos-de-uma-fonte-só) |
| Divergências | `cnes-divergence-v1` | as duas nunca viram divergência nem contam em `conflict_count` |
| Serving | `cnes-serving-v1` | não muda |

O raw nacional (DATASUS PF) continua com 14 colunas, então o valor nacional hoje é sempre nulo.

### Nomes da pessoa

`NOME_PROFISSIONAL` e `NOME_SOCIAL` saem das duas normalizações em Unicode NFC e sem espaços nas
pontas (`with_person_names`, em `sources/cnes/contract.py`). Acento, caixa e espaços internos ficam
como na fonte. `JOSÉ` no local e `JOSE` no nacional continuam uma divergência: as fontes informam
textos diferentes.

Antes, só o nome local era transformado, para NFKD, e nomes iguais com acento contavam em
`conflict_count`. Sobre a troca:

- O raw guarda o nome como o agente enviou, e cada run normaliza a cadeia inteira de novo. Uma
  cadeia de FULL antigo com DELTA novo sai toda em NFC, sem exigir FULL. O nome não faz parte da
  identidade do DELTA.
- Publicações anteriores ficam como estão, com o nome local em NFKD. Quem compara textos de runs
  diferentes normaliza os dois lados.
- Uma run normalizada pela versão antiga e reconciliada pela nova ainda pode ter a divergência
  falsa. A run seguinte corrige.

### Campos de uma fonte só

`_single_source_fields` é a última coluna do `cnes.parquet`, do tipo
`Struct{local: List[String], national: List[String]}`. Cada lista traz o nome dos campos que só
aquela fonte informou no vínculo, e nunca o valor:

- Entram só os campos comparados, sempre nesta ordem: `CPF`, `NOME_PROFISSIONAL`, `NOME_SOCIAL`,
  `SEXO`, `TIPO_VINCULO`, `SUS`, `CH_TOTAL`, `CH_AMBULATORIAL`, `CH_OUTRAS`, `CH_HOSPITALAR`.
- Nulo e texto em branco contam como não informado. Zero conta como informado, e o agente envia 0
  quando a base local não tem a carga.
- As listas ficam vazias quando as duas fontes informam os mesmos campos e também quando o vínculo
  só existe em uma fonte. `_source_manifest_ids` separa os casos: tem dois ids no primeiro e um no
  segundo.
- Texto em branco no local com valor no nacional aparece em `national` e continua em
  `cnes_divergences.parquet`, como antes.
- O nacional não traz `NOME_SOCIAL` nem `SEXO`. Os preenchidos no local aparecem em `local`.

A coluna não muda valor escolhido, divergências, contagens nem serving.

## Para quem lê o reconciliado

- `reconciliation/{tenant}/{competencia}/{run}/cnes.parquet` no v1 não tem as duas colunas do
  estabelecimento, e no v1 e no v2 não tem `_single_source_fields`.
  Publicação é imutável e nada é reescrito: quem lê confere se a coluna existe e trata a ausência
  como nulo. Sem `_single_source_fields`, não se sabe quem informou o campo. Nenhum componente
  valida o texto de `schema_version` das camadas normalizada e reconciliada.
- As colunas do estabelecimento se repetem em cada vínculo. Numa cadeia mista, um mesmo CNES pode
  ter linhas com e sem nome; use o primeiro valor não nulo do CNES.
