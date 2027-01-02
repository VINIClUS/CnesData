# Produção SUS por competência

Esta página explica as contas de `GET /api/v1/dashboard/production`: de onde sai cada número, o que
ele não prova e por que SIA e BPA não são somados direto. Use quando for mostrar, exportar ou
conferir a produção. O código está em `apps/central_api/src/central_api/services/production.py`.

## Fontes

A rota lê só a camada `reconciliation/` da publicação vigente de cada dataset, com sha256 conferido.

| Dataset | Arquivo | Quantidade | Valor |
|---|---|---|---|
| `sia` | `sia.parquet` | `SIA_APA`, `SIA_BPI` e `SIA_BPIHST`, apresentada | só `SIA_APA` |
| `bpa` | `bpa.parquet` | `BPA_C` e `BPA_I`, apresentada | não tem |
| `sihd` | `sihd.parquet` | procedimentos da AIH | `PA_VALOR` |
| `cnes` | `cnes.parquet` | não tem | não tem |

Fonte sem publicação, ou com publicação fora da retenção do plano, entra em `missing_sources`. Só o
que depende dela fica null; zero quer dizer publicado e zerado. Competência sem nenhuma publicação
responde 200 com as quatro fontes ausentes. Se todas as publicações dela venceram, a resposta é 403.

## Formatos conferidos antes de cruzar

| Campo | Origem | Publicado |
|---|---|---|
| Competência | `AAAAMM` nas três fontes | `AAAA-MM` nas três |
| CNES | 7 caracteres | SIA e SIHD: zeros à esquerda até 7; BPA: inválido vira null |
| Procedimento | 10 dígitos, com o verificador | BPA: inválido vira null; SIA e SIHD: como veio |

O cruzamento usa o código exato, sem completar zeros. Código que não tem 10 dígitos ou um grupo
oficial fica no grupo de `code` null, e os grupos somam o mesmo que os totais. Os nomes dos nove
grupos vêm de `tb_grupo.txt` da Tabela Unificada do SIGTAP de 12/2026.

## Valor aprovado

- Fica separado por fonte. O total soma as fontes com valor.
- O SIA sem nenhuma linha APAC tem valor null, mesmo publicado. O SIASUS esvazia a produção APAC no
  fechamento da competência, então uma extração tardia não prova que o valor foi zero. Pelo mesmo
  motivo, grupo sem APAC tem valor ambulatorial null.
- `previous_cents` é a competência anterior, null se falta o valor dela ou o da pedida. No total, também é null
  se as fontes com valor mudaram: a diferença seria da fonte, não da produção.
- A série tem sempre seis competências consecutivas; a lacuna é null.
- **Valor aprovado não representa pagamento.**
- O valor do SIHD inclui AIH rejeitada (`AH_SITUACAO` 1). O processor não filtra a situação nem a
  publica em `sihd.parquet`, e a rota não tem como separar.

## Internações

Cada linha de `sihd.parquet` é um procedimento em um CNES e guarda as AIHs dele. Somar `aih_count`
conta a mesma AIH uma vez por procedimento, então a rota conta identificadores distintos de
`AIH_IDS`, que nunca saem na resposta. Uma AIH com procedimentos em dois CNES aparece nos dois
hospitais e uma vez no total. AIH sem nenhum procedimento não está no arquivo; a rejeitada está, e
entra na contagem e no valor por AIH. O CNES é o da linha de procedimento (`PA_CNES`), que pode
diferir do CNES da internação.

## Sobreposição de SIA e BPA

O registro individualizado existe em até três cópias: digitado no BPA-Mag (`BPA_I`), importado no
SIASUS (`SIA_BPI`) e movido para o histórico no fechamento (`SIA_BPIHST`). Por estabelecimento,
procedimento e competência:

- `received_rows` soma as linhas das três;
- `estimated_canonical_rows` fica com a maior das três;
- `possible_overlap_rows` é a diferença.

**É um indício, não duplicidade confirmada.** As publicações trazem totais por grupo, sem uma chave
de linha comum. Cinco linhas no BPA e cinco no SIA podem ser as mesmas cinco ou dez atendimentos
diferentes. A conta assume o primeiro caso: dá o mínimo de registros distintos e o máximo de
repetição. A tela não deve chamar essas linhas de "tratadas" nem de "duplicadas".

`procedures.ambulatory` e a quantidade dos grupos usam a mesma regra, para não contar o
individualizado duas vezes; APAC (`SIA_APA`) e `BPA_C` entram inteiros. `by_source` traz as
quantidades sem desconto. Sem SIA ou sem BPA, `possible_overlap` é null, mas o desconto entre
`SIA_BPI` e `SIA_BPIHST` continua valendo na quantidade.

## Cobertura

`network_total` conta os CNES com vínculo na publicação do CNES, e é null sem ela.
`with_production_in_network` é o numerador para a cobertura. `with_production` inclui quem produziu
e não está nessa lista, e por isso pode passar do total.

## Custo

Uma chamada faz 1 `GetItem` e 2 `Query`. A frio, soma 2 `GetObject` por publicação lida, até 14
publicações: seis de SIA, seis de SIHD, uma de BPA e uma de CNES. Os números estão fixados em
`apps/central_api/tests/routes/test_production.py`.

Medição de 2027-01-02 com dados sintéticos, sem HTTP, DynamoDB nem S3, com as seis competências
publicadas do mesmo tamanho. O tempo é a faixa do p50 em quatro execuções, com a máquina de 8
núcleos dividida com outras cargas (load de 12 a 18); serve para comparar ordens de grandeza.

| Linhas de origem por competência | A frio | Em cache | Pico extra de memória | Cache |
|---|---|---|---|---|
| 30 mil | 57 a 139 ms | 54 a 161 ms | 57 MB | 0,9 MB |
| 600 mil | 171 a 371 ms | 134 a 358 ms | 95 MB | 12,1 MB |
