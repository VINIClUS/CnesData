# Vínculos publicados na API

Como a `central_api` responde panorama, força de trabalho, busca e detalhe de vínculos, e o que
cada número significa. Leia antes de mudar uma contagem ou criar outra rota sobre
`reconciliation/`.

## Rotas

Todas ficam sob `/api/v1/dashboard`, leem só a publicação vigente da competência e seguem o
entitlement e a retenção do serving.

| Rota | O que devolve |
|---|---|
| `GET /overview?competencia=` | profissionais, estabelecimentos, vínculos e comparação, no total e por CNES |
| `GET /workforce?competencia=` | vínculos locais por grupo de ocupação e por faixa de carga horária |
| `POST /assignments/search` | página de vínculos com filtros; termo de busca no corpo |
| `GET /assignments/{id}?competencia=` | valores local e nacional de um vínculo e quando cada fonte chegou |

| Resposta | Quando |
|---|---|
| 404 `competence_not_published` | a competência não tem publicação |
| 404 `assignment_not_found` | o id não é da publicação vigente, inclusive depois de uma republicação; refaça a busca |
| 409 `comparison_unavailable` | filtro de situação ou de campo sem o CNES nacional |
| 503 `active_serving_unavailable` | manifesto ou parquet publicado inválido |
| 503 `server_busy`, com `Retry-After` | 4 execuções em curso e nenhuma vaga em 3 s |

## Uma classificação só

`services/assignment_table.py` transforma `cnes.parquet` e `cnes_divergences.parquet` em uma linha
por vínculo. As quatro rotas leem essa tabela, por isso os totais batem entre elas.

- **Lado da linha:** vem do id do manifesto normalizado de cada fonte no `RunManifest`.
- **Situação:** `match`, `different`, `local_only` ou `national_only`. Sem o CNES nacional, a
  situação e as contagens de comparação são null, nunca `local_only`.
- **CBO diferente:** a chave do processor inclui o CBO, então a troca de CBO chega como um só-local e
  um só-nacional. Quando há exatamente um de cada para a mesma pessoa e o mesmo CNES, os dois viram
  um vínculo `different`. Com mais de um de qualquer lado, ou sem documento, CNES ou CBO, continuam
  exclusivos.
- **Sem CNES:** o vínculo conta nos totais e em uma linha de `by_establishment` com `cnes` null, mas
  não em `establishments`.
- **Campos:** `weekly_hours` junta os quatro `CH_*`, e `other` junta nome, nome social, SUS, sexo e
  CPF. Um vínculo pode contar em mais de um campo, então a soma dos campos pode passar de
  `different`.

### Diferença para o serving `cnes/overview`

Com P = número de pares de CBO:

| Aqui | No serving |
|---|---|
| `match` | `match_count` − `conflict_count` |
| `different` | `conflict_count` + P |
| `local_only`, `national_only` | a contagem do serving − P |
| soma das situações | `reconciled_row_count` − P |
| `professionals` | `active_professional_count` |

No serving, `match_count` inclui os vínculos com conflito.

## Busca

- `counts` aplica todos os filtros, menos o de situação. `total` aplica todos.
- O termo encontra parte do nome (sem acento nem caixa) e o começo do CBO ou do CNES. CNS só com os
  15 dígitos. CPF não encontra ninguém.
- O nome de registro de quem tem nome social só encontra por inteiro, e a resposta mostra o nome
  social. Com trechos daria para reconstruir o nome oculto.
- `occupation` e `hours_band` usam o valor local; o nacional só entra em vínculo só nacional. Cada
  barra de `/workforce` é `match` + `different` + `local_only` da busca com o mesmo filtro.
- A ordem é nome, CNES, CBO e posição no arquivo.

## Grupos de ocupação

O prefixo mais longo decide. O mapa está em `services/occupation_groups.py`.

| Grupo | Prefixos |
|---|---|
| `nursing_technicians` | 3222, menos os de agente |
| `nurses` | 2235 |
| `health_agents` | 322255, 322260, 515105, 515125, 515130, 515140, 5151F1 |
| `physicians` | 225, 2231 |
| `dentistry` | 2232, 3224 |
| `other` | qualquer outro |

Fontes, consultadas em 2027-01-02: tabelas
[famílias](https://www.gov.br/trabalho-e-emprego/pt-br/assuntos/cbo/servicos/downloads/cbo2002-familia.csv)
e [ocupações](https://www.gov.br/trabalho-e-emprego/pt-br/assuntos/cbo/servicos/downloads/cbo2002-ocupacao.csv)
da CBO 2002. Os códigos 2231* e 5151F1 só existem na `tb_ocupacao` do SIGTAP (2026-12). O 322260 só
aparece no [dicionário do Firebird](../data-dictionary-firebird-bigquery.md).

O dicionário chama o 322210 de agente de combate legado. Na CBO ele é técnico de enfermagem de
terapia intensiva, e o mapa segue a CBO.

## Faixas de carga horária

A tela tem <20, 20, 30, 40 e >40. Valor intermediário fica na faixa que começa antes dele: 24 em
20–29, 36 em 30–39. A resposta traz os limites de cada faixa. Carga nula vai para `not_informed`, e a
soma das seis faixas é o total de vínculos locais. O agente envia 0 quando a base local não tem a
carga, e esse vínculo cai em `under_20`.

## Dado pessoal

- CPF não entra na tabela classificada. Os bytes do parquet, que têm CPF e CNS, ficam no cache em
  memória do `PublishedReader`. CNS sai como `•••• 1234`, e null se ausente ou
  com 4 caracteres ou menos.
- O nome social de uma linha vale para todas as linhas da pessoa, unidas pelo CNS ou pelo CPF.
- CPF e sexo diferentes aparecem só como diferença, com `withheld`. O nome de registro de quem tem
  nome social também.
- Busca e detalhe gravam `pii_access`, com o número de linhas e sem o termo. O 422 destas rotas não
  devolve o valor recebido.

## Limites

- Quando só uma fonte informou um campo, a publicação guarda o valor dela e não diz qual foi. O
  detalhe mostra o mesmo valor nos dois lados, com `differs` false.
- O processor decompõe os acentos do nome local e não os do nacional. Nomes iguais com acento podem
  contar como diferença em `other`, aqui e no serving.
- CBO e tipo de vínculo saem em código, sem descrição.
- A pessoa é o CNS ou, sem ele, o CPF, como no processor. Quem tem CNS em uma fonte só conta duas
  vezes.
- `professionals` de `/workforce` é o mesmo do panorama e inclui quem só está no nacional.
- `received_at` é o relógio de quem gerou o manifesto raw que a publicação usou. O `/sources` mostra
  o último envio, que pode ser posterior.

## Custo

Cada leitura faz um `GetItem` de membership e dois `Query`. A frio, soma três `GetObject`. A primeira
de panorama ou detalhe de uma run soma ainda um `Query` e um `GetObject` por manifesto raw dela.

O container tem 1 GB, e três limites protegem a memória:

- a tabela classificada fica pronta no cache do `PublishedReader` (64 MB, por tenant e run) e é
  compartilhada entre as requisições;
- só uma requisição classifica cada run; as outras esperam o mesmo resultado ou o mesmo erro, e erro
  não fica em cache;
- as quatro rotas dividem 4 execuções simultâneas por processo.

Medido em 2027-01-02 com uvicorn em 1 GB sem swap e 1 CPU, 21 mil linhas e ondas de 40
requisições: pico de 173 MB com uma competência por onda e de 287 MB com nove misturadas. Nesse
segundo caso, 12 das 40 primeiras receberam 503.
