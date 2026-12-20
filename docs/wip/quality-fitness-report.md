# QLT-14: relatório inicial de fitness de arquitetura

Refs #761, #726. Medido em 2026-12-19 sobre `develop` 77fc047f (depois do #770) com as
ferramentas deste PR, já com o achado 1 da auditoria resolvido: 3 `__init__.py` novos e
`cnes_contracts.manifests` como namespace declarado.
Definições e calibração: `docs/quality.md`, seção Fitness de arquitetura. A seção "Saída do
gerador" é a saída de `nightly.d/60-fitness-report.sh` (títulos rebaixados um nível). O churn
foi medido num clone completo: o histórico começa em 2026-03-10, e a janela de 180 dias, de
2026-06-22 em diante, cobre 606 dos 1490 commits do branch. O resto é análise manual.

## Resumo

- 40 componentes Python, 24 pacotes Go (3 `main`, 6 folhas `internal/*` fora de D).
  - O #770 removeu `data_processor.migration`.
  - Entraram 4 componentes que eram namespace packages invisíveis ao grimp:
    - `central_api.services`, `central_api.schemas` e `data_processor.sources.sihd`, que
      ganharam `__init__.py`;
    - `cnes_contracts.manifests`, que a produção exige como namespace
      (`tests/production/infra/test_processing_origins.py`). Ele está declarado em
      `quality/fitness-namespaces.txt` e entra no grafo como raiz do grimp.
- Gate de D (`fitness-main-sequence`, 8 chaves, tolerância 5): `cnes_domain` 5.39,
  `cnes_domain.control_plane` 7.04, `cnes_domain.orchestration` 23.21,
  `cnes_infra.control_plane` 38.0, `cnes_domain.billing` 47.62, `cnes_infra.billing` 70.4,
  `central_api.routes` 93.61, `cnes_domain.ports` 99.43 (score = 100*(1-D)).
  - Os 4 pacotes novos aumentaram o Ca de 7 dessas chaves. Todas as mudanças ficaram dentro da
    tolerância: a maior queda foi 1.16 ponto, em `cnes_infra.billing`, e `cnes_domain.ports`
    subiu 1.25. A baseline foi regravada com os valores medidos.
- Gate de ciclos (`fitness-cycles`, uma chave por aresta, 11 chaves): 4 ciclos de runtime.
  A dívida medida no relatório é de 115 pares de módulos nessas 11 arestas.
  Somando TYPE_CHECKING, `cnes_domain.billing` fecha mais 4 arestas (só relatório).
- Mixins: `DynamoDBControlPlane` 9 (o #768 tirou `DeprecatedRawQueryMixin`),
  `DynamoBillingCatalog` 4, `DynamoQuotaReservations` 3.
- Hotspots: os 4 primeiros são de `cnes_infra/control_plane` (`dynamodb_claims.py` 29 x 112,
  `dynamodb_adapter.py` 31 x 100, `dynamodb_publication.py`, `dynamodb_codec.py`).

## Os 5 piores componentes por D

Os quatro primeiros têm D = 1. Três são minúsculos (Ca <= 3, até 2 unidades concretas), e o
quarto é contrato canônico. Por isso a lista abaixo também traz os piores do gate.

| Componente | D | zona calculada | veredito | por quê |
|---|---|---|---|---|
| `central_api.serving` | 1.00 | dor | falso positivo | 1 classe concreta (`S3SignedServingAccess`) e 5 de dados; folha de adapter usada pela composição do app (Ca = 2), churn 5. É o equivalente Python da folha idiomática do Go. |
| `cnes_contracts.manifests` | 1.00 | dor | falso positivo | Ca = 22, Ce = 0, churn 15 (2 commits são o `__init__.py` posto e tirado neste PR). Os 10 modelos pydantic contam como concretos porque têm validador público (`field_validator`/`model_validator`); somam-se 3 funções de validação, e só os 2 `StrEnum` são dados. Invariante no próprio modelo é o desenho certo para contrato, e a estabilidade vem do versionamento de schema (drift em `ci_python_gate.sh`), não de abstração. Mostra um limite da calibração: validador público torna o modelo concreto. |
| `cnes_domain.pipeline` | 1.00 | dor | falso positivo | Só `CircuitBreaker`: utilitário estável e sem mudança na janela (churn 0). Zona de dor só dói em componente estável que muda. |
| `cnes_infra.observability` | 1.00 | dor | falso positivo | `JsonLogFormatter` + `configure_json_stdout`, Ca = 3, churn 4. Mesmo caso: estável e não volátil. |
| `cnes_domain` (raiz) | 0.95 | dor | dor real, concentrada | Ca = 71. `types.py` e `validators.py` são núcleo de valor e são estáveis por desenho, então nessa parte é falso positivo. Mas a raiz também tem `outbox_dispatcher.py`, que importa `ports`, e `public_leads.py`/`refresh_tokens.py`, importados por `ports`: é isso que fecha o ciclo `cnes_domain <-> ports <-> control_plane`. |

A raiz `cnes_contracts` saiu da lista: com `manifests` no grafo, ela tem Ce = 1 e D = 0.83.

Piores do gate (Ca+Ce e unidades >= 19):

| Componente | D | veredito | por quê |
|---|---|---|---|
| `cnes_domain.control_plane` | 0.93 | dor real | A = 0 com Ca = 66 e churn 44; `entities.py` é hotspot (9 x 131). Funções puras de transição são o concreto certo, mas cada mudança em `entities.py` se propaga a 66 módulos. |
| `cnes_domain.orchestration` | 0.77 | dor real | Ca = 17, 1 abstrato em 24 unidades. Contém `dispatch_admission.py` (D-2) e o ciclo com `source_definitions`. |
| `cnes_infra.control_plane` | 0.62 | dor real | Um adapter não deveria ser estável: 18 dos 31 módulos de Ca são de `billing`, que importa sobretudo `dynamodb_codec` e `dynamodb_keys` (37 pares). Tem os 4 maiores hotspots e o god-object de 9 mixins (D-1). |
| `cnes_domain.billing` | 0.52 | dor moderada | Ca = 60; os Protocols levam A a 0.33, quase na faixa da sequência. |

## Os 5 piores componentes por profundidade

| Componente | profundidade | veredito | por quê |
|---|---|---|---|
| `central_api.schemas` | 1.33 | falso positivo | Novo no grafo. Um módulo de schemas pydantic, 6 de dados e 1 modelo com validador; superfície 3: tamanho, não forma. |
| `cnes_domain` | 2.16 | falso positivo | Smart constructors e validadores (`parse_tenant_id`, `validate_cpf`, `require_*`) são curtos por desenho; a profundidade deles é a invariante que garantem. |
| `cnes_infra.aws` | 2.64 | raso real, concentrado | `mode_canary_frames.py` exporta 21 funções, várias de uma linha (`digest`, `stamp`, `refuse`, `canonical_text`) que poderiam ser privadas. |
| `data_processor.adapters` | 2.78 | falso positivo | Os adapters montam DataFrames polars numa única expressão encadeada, e statement subconta pipeline declarativo. |
| `central_api.auth` | 2.88 | falso positivo | Superfície 8: tamanho, não forma. |

`central_api.routes` (3.20) caiu para o 6º lugar e continua falso positivo: o handler FastAPI é
função pública cujos parâmetros são `Depends` de injeção, e a interface real é o OpenAPI,
travado por drift.

Módulos largos e rasos (superfície >= 20): `control_plane/dynamodb_keys.py` (0.34, superfície
62), `billing/keys.py` (0.61, 71), `billing/disabled.py` (0.70), `billing/capacity_counters.py`
(0.79) e `cnes_domain/billing/validation.py` (0.91). Os dois de chave são raso real da mesma
família de D-3: o layout de item vaza em dezenas de funções de uma linha. Parte disso é
intencional, porque a regra ast-grep `tenant-key-outside-helper` exige um helper único para a
chave. `dynamodb_quota_items.py` vem logo depois (1.77, superfície 75).

## Go

Os piores por D são `internal/delta` (0.75, Ca = 6), `internal/extractor` (0.73) e `audit`,
`queue` e `secrets` (0.67). Todos são concretos e consumidos por poucos pacotes.
- `delta`: dor potencial. `store.go` tem complexidade 132, mas só 2 commits na janela, e fica
  fora dos 20 hotspots.
- Os demais: falso positivo provável. São provedores concretos com Ca entre 2 e 4, e as
  interfaces estão no consumidor, como o idioma pede.

As 6 folhas `internal/*` (`platform` com Ca = 8, `obs` com Ca = 5) ficam fora de D pela
calibração.

## Ligação com D-1, D-2 e D-3

- **D-1 (#758), `DynamoDBClaims`.**
  - O que a métrica pega:
    - `cnes_infra.control_plane` na zona de dor (D = 0.62, no gate, score 38.0);
    - `dynamodb_claims.py` como hotspot nº 1 (29 commits x 112 de complexidade) e
      `dynamodb_adapter.py` como nº 2;
    - `DynamoDBControlPlane` com 9 mixins;
    - o ciclo `billing <-> control_plane` (37 + 20 pares).
  - A profundidade de módulo não pega D-1: `dynamodb_claims.py` tem superfície 17 e
    profundidade 13.4. O problema é o `self` compartilhado do god-object, não uma interface
    larga.
  - Medida de sucesso: mixins de `DynamoDBControlPlane` (9 -> 8), score de hotspot de
    `dynamodb_claims.py` e score de `cnes_infra.control_plane`.
- **D-2 (#759), `EnvironmentAdmission`.**
  - O que a métrica pega: `cnes_domain.orchestration` na zona de dor (D = 0.77, score 23.21).
    `dispatch_admission.py` tem profundidade 6.19, coerente com o QLT-03 ("interface já
    razoavelmente profunda").
  - A duplicação das regras do permit, entre `control_plane/environment_gate.py` (3.53) e
    `dynamodb_environment_gate.py` (5.17), não aparece em nenhuma métrica estrutural. Quem
    decide é o teste de contrato proposto em D-2.
  - O mesmo componente tem o ciclo `orchestration <-> source_definitions` (3 + 3), que não faz
    parte de D-2 (próximos candidatos).
- **D-3 (#760), `QuotaLedger`.**
  - O D de componente não pega D-3: `cnes_infra.billing` está perto da sequência (D = 0.30,
    I = 0.65), porque um pacote instável pode ser concreto.
  - Os sinais estão em outro lugar:
    - `dynamodb_quota_items.py` com superfície 75 e profundidade 1.77;
    - a aresta `control_plane -> billing` do ciclo (20 pares; `dynamodb_quota_items` é
      importado por `dynamodb_billing`, `dynamodb_billing_fences`, `dynamodb_tenants`,
      `edge_capacity` e `edge_registration`);
    - `DynamoQuotaReservations` com 3 mixins.
  - Medida de sucesso: os 20 pares da aresta `control_plane -> billing` caírem no relatório
    noturno (a chave do gate só sai quando a aresta deixa de fechar ciclo), e a superfície de
    `dynamodb_quota_items`.

## Próximos candidatos

1. **Ciclo `cnes_infra.billing <-> cnes_infra.control_plane` (57 pares).**
   - Dos 37 pares de `billing -> control_plane`, 33 vão para `dynamodb_codec` (15),
     `dynamodb_keys` (15) e `dynamodb_run_codec` (3). Um pacote neutro de codec e chave
     DynamoDB remove esses 33 sem mexer em D-1 ou D-3.
   - Os 4 restantes dependem de D-1 e D-3, e a direção só quebra com eles:
     - `dynamodb_revocation.py` e `dynamodb_revocation_units.py` importam e instanciam
       `DynamoDBControlPlane` de `dynamodb_adapter` (2 pares, o god-object de D-1);
     - `dynamodb_quota_recovery.py` importa constantes de `billed_tenant` e
       `edge_registration` (2 pares, D-3).
2. **Ciclo `cnes_domain <-> ports <-> control_plane`.**
   - `ports` importa `types`, `validators`, `public_leads` e `refresh_tokens` da raiz.
   - A raiz importa `ports` via `outbox_dispatcher.py`.
   - Tirar `outbox_dispatcher` da raiz quebra o ciclo com `ports`; `ports <-> control_plane`
     (2 + 1 pares) é o resto.
3. **Ciclo `central_api <-> central_api.routes` (25 + 8 pares).**
   - Na ida, `app.py` monta as rotas. `billing_deps.py` importa `raw_jobs` no topo do módulo e
     as demais rotas dentro de função; `deps.py` importa rotas só dentro de função. Os dois
     fazem isso para montar overrides.
   - Na volta, as rotas importam `deps`, `agent_auth`, `ratelimit` e `validation_errors` da
     raiz.
   - Mover só as dependências comuns não basta, porque `deps.py` e `billing_deps.py` também
     importam rota. O ciclo sai invertendo a montagem: cada rota expõe o próprio override.
4. **Ciclo `orchestration <-> source_definitions` (3 + 3).** `source_catalog` registra as
   definições, e as definições importam `source_catalog`.
5. **`cnes_domain.control_plane`.** `entities.py` é o hotspot de domínio de maior
   complexidade (131).
6. **Go `internal/delta`.** `store.go` tem complexidade 132 e é importado por 6 pacotes.

## Limitações e decisões

Decisões do dono no PR #772:
- Go fica só no relatório noturno. Com tolerância de 5 pontos, nenhum pacote não-main tem
  Ca+Ce >= 19 (o máximo é 13).
- Tolerância de 5 pontos e massa >= 19 ficam como estão. Com isso, 32 dos 40 componentes Python
  ficam só no relatório.
- A calibração Python fica como está: `NewType`/`TypeAlias` fora das unidades e dados fora do
  denominador de A.
- O gate de ciclos conta uma ocorrência por aresta de componente. A contagem por par de módulos
  fica no relatório como medida da dívida.
- O #762 (aceite como piso no ratchet de score) entrou antes. Este PR foi rebaseado sobre ele, e
  o gate de D usa o piso decimal e o update que só sobe.

Limitações:
- **Aproximações.**
  - A profundidade conta statements, então subconta pipeline polars encadeado.
  - Mixin casa bases pelo nome da classe.
  - A complexidade dos hotspots é aproximada (não é o C901).
  - TS/web ficou fora: era opcional na primeira versão.
- **Pré-condições do grafo e do churn** (achados 1 e 2 da auditoria).
  - O grimp só enxerga diretório de `src` sem `__init__.py` passado como raiz. Namespace
    intencional vai em `quality/fitness-namespaces.txt`, com o motivo. Fora da lista, os
    gates 33 e 34 e o nightly falham com rc=2 e `fitness_namespace_package dir=...` em vez
    de medir sem ele. Entrada sem motivo ou obsoleta também dá rc=2.
  - Em clone raso, o `git log` conta a árvore inteira de cada commit de fronteira como
    alteração. O nightly falha com rc=2, e o job `heavy` faz checkout com `fetch-depth: 0`.
- **Gate de profundidade, mixins ou hotspots.** Só depois de D-1 (#758) e D-3 (#760), com a
  linha de base pós-refatoração.

## Saída do gerador

Saída de `scripts/quality/nightly.d/60-fitness-report.sh`. Definições e calibração em
`docs/quality.md`, seção Fitness de arquitetura.

### Python: componentes por D

| Componente | Ca | Ce | Ce só TYPE_CHECKING | I | A | D | zona | gate | churn |
|---|---|---|---|---|---|---|---|---|---|
| central_api.serving | 2 | 0 | 1 | 0.00 | 0.00 | 1.00 | dor | não | 5 |
| cnes_contracts.manifests | 22 | 0 | 0 | 0.00 | 0.00 | 1.00 | dor | não | 15 |
| cnes_domain.pipeline | 2 | 0 | 0 | 0.00 | 0.00 | 1.00 | dor | não | 0 |
| cnes_infra.observability | 3 | 0 | 0 | 0.00 | 0.00 | 1.00 | dor | não | 4 |
| cnes_domain | 71 | 1 | 0 | 0.01 | 0.04 | 0.95 | dor | sim | 25 |
| cnes_domain.control_plane | 66 | 5 | 2 | 0.07 | 0.00 | 0.93 | dor | sim | 44 |
| cnes_contracts | 5 | 1 | 0 | 0.17 | 0.00 | 0.83 | dor | não | 19 |
| cnes_infra | 5 | 1 | 0 | 0.17 | 0.00 | 0.83 | dor | não | 18 |
| cnes_domain.orchestration | 17 | 4 | 3 | 0.19 | 0.04 | 0.77 | dor | sim | 19 |
| central_api.schemas | 3 | 1 | 0 | 0.25 | 0.00 | 0.75 | dor | não | 6 |
| cnes_infra.executor | 6 | 2 | 0 | 0.25 | 0.00 | 0.75 | dor | não | 18 |
| cnes_infra.object_store | 3 | 1 | 0 | 0.25 | 0.00 | 0.75 | dor | não | 19 |
| cnes_infra.auth | 11 | 5 | 3 | 0.31 | 0.00 | 0.69 | dor | não | 40 |
| cnes_infra.audit | 2 | 1 | 1 | 0.33 | 0.00 | 0.67 | dor | não | 19 |
| data_processor.adapters | 5 | 3 | 0 | 0.38 | 0.00 | 0.62 | dor | não | 15 |
| cnes_infra.control_plane | 31 | 19 | 12 | 0.38 | 0.00 | 0.62 | dor | sim | 224 |
| billing_worker | 0 | 3 | 0 | 1.00 | 0.57 | 0.57 | inutilidade | não | 8 |
| cnes_domain.billing | 60 | 10 | 2 | 0.14 | 0.33 | 0.52 | dor | sim | 48 |
| cnes_domain.auth | 3 | 0 | 0 | 0.00 | 0.50 | 0.50 | dor | não | 2 |
| cnes_infra.public_leads | 1 | 1 | 0 | 0.50 | 0.00 | 0.50 | dor | não | 5 |
| central_api | 8 | 9 | 6 | 0.53 | 0.00 | 0.47 | sequência | não | 100 |
| data_processor.pipeline | 5 | 6 | 6 | 0.55 | 0.00 | 0.45 | sequência | não | 18 |
| cnes_infra.aws | 6 | 7 | 5 | 0.54 | 0.02 | 0.44 | sequência | não | 29 |
| data_processor.orchestration | 3 | 5 | 6 | 0.62 | 0.00 | 0.38 | sequência | não | 26 |
| central_api.services | 9 | 12 | 10 | 0.57 | 0.12 | 0.30 | sequência | não | 47 |
| central_api.auth | 4 | 1 | 1 | 0.20 | 0.50 | 0.30 | sequência | não | 4 |
| cnes_infra.billing | 20 | 37 | 1 | 0.65 | 0.05 | 0.30 | sequência | sim | 115 |
| data_processor.sources.bpa | 1 | 4 | 4 | 0.80 | 0.00 | 0.20 | sequência | não | 9 |
| data_processor.sources.sihd | 1 | 4 | 3 | 0.80 | 0.00 | 0.20 | sequência | não | 10 |
| data_processor.sources.sia | 1 | 5 | 4 | 0.83 | 0.00 | 0.17 | sequência | não | 8 |
| central_api.routes | 3 | 19 | 4 | 0.86 | 0.07 | 0.06 | sequência | sim | 109 |
| cnes_domain.ports | 26 | 6 | 4 | 0.19 | 0.82 | 0.01 | sequência | sim | 38 |
| central_api.repositories | 0 | 0 | 0 | - | - | - | indefinida | não | 8 |
| cnes_domain.contracts | 2 | 0 | 0 | 0.00 | - | - | indefinida | não | 1 |
| cnes_domain.models | 1 | 1 | 0 | 0.50 | - | - | indefinida | não | 1 |
| cnes_domain.orchestration.source_definitions | 4 | 3 | 0 | 0.43 | - | - | indefinida | não | 4 |
| cnes_domain.processing | 0 | 1 | 0 | 1.00 | 0.00 | 0.00 | sequência | não | 1 |
| cnes_infra.ingestion | 1 | 3 | 2 | 0.75 | 0.25 | 0.00 | sequência | não | 13 |
| data_processor | 0 | 7 | 5 | 1.00 | 0.00 | 0.00 | sequência | não | 63 |
| data_processor.sources | 0 | 0 | 0 | - | - | - | indefinida | não | 1 |

### Python: ciclos entre componentes

Arestas de runtime dentro de um ciclo (gate `fitness-cycles`, uma chave por aresta):

- central_api -> central_api.routes: 25 imports
- central_api.routes -> central_api: 8 imports
- cnes_domain -> cnes_domain.ports: 2 imports
- cnes_domain.control_plane -> cnes_domain: 8 imports
- cnes_domain.control_plane -> cnes_domain.ports: 1 imports
- cnes_domain.orchestration -> cnes_domain.orchestration.source_definitions: 3 imports
- cnes_domain.orchestration.source_definitions -> cnes_domain.orchestration: 3 imports
- cnes_domain.ports -> cnes_domain: 6 imports
- cnes_domain.ports -> cnes_domain.control_plane: 2 imports
- cnes_infra.billing -> cnes_infra.control_plane: 37 imports
- cnes_infra.control_plane -> cnes_infra.billing: 20 imports

Dívida: 115 pares de módulos em 11 arestas de ciclo.

Arestas que só fecham ciclo somando os imports de TYPE_CHECKING (só relatório):

- cnes_domain.billing -> cnes_domain: 13 imports
- cnes_domain.billing -> cnes_domain.control_plane: 10 imports
- cnes_domain.billing -> cnes_domain.ports: 3 imports
- cnes_domain.ports -> cnes_domain.billing: 4 imports

### Profundidade

Statements de implementação por ponto de superfície pública; menor é mais raso.

| Componente | profundidade | superfície | statements |
|---|---|---|---|
| central_api.schemas | 1.33 | 3 | 4 |
| cnes_domain | 2.16 | 57 | 123 |
| cnes_infra.aws | 2.64 | 219 | 579 |
| data_processor.adapters | 2.78 | 51 | 142 |
| central_api.auth | 2.88 | 8 | 23 |
| central_api.routes | 3.20 | 179 | 573 |
| cnes_infra.billing | 3.50 | 654 | 2287 |
| cnes_contracts.manifests | 3.89 | 47 | 183 |
| cnes_infra.audit | 4.00 | 7 | 28 |
| data_processor | 4.03 | 91 | 367 |

Módulos com superfície >= 20, do mais raso:

| Módulo | profundidade | superfície | statements |
|---|---|---|---|
| packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_keys.py | 0.34 | 62 | 21 |
| packages/cnes_infra/src/cnes_infra/billing/keys.py | 0.61 | 71 | 43 |
| packages/cnes_infra/src/cnes_infra/billing/disabled.py | 0.70 | 33 | 23 |
| packages/cnes_infra/src/cnes_infra/billing/capacity_counters.py | 0.79 | 24 | 19 |
| packages/cnes_domain/src/cnes_domain/billing/validation.py | 0.91 | 54 | 49 |
| apps/data_processor/src/data_processor/orchestration/attempt_store.py | 1.55 | 22 | 34 |
| packages/cnes_domain/src/cnes_domain/control_plane/dispatch_start.py | 1.58 | 24 | 38 |
| packages/cnes_infra/src/cnes_infra/aws/mode_canary_frames.py | 1.63 | 67 | 109 |
| packages/cnes_infra/src/cnes_infra/billing/dynamodb_items.py | 1.69 | 77 | 130 |
| packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_items.py | 1.77 | 75 | 133 |

### Mixins

| Classe | mixins | arquivo | bases |
|---|---|---|---|
| DynamoDBControlPlane | 9 | packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_adapter.py | DynamoBillingMixin, DynamoBilledTenantMixin, DynamoEdgeRegistrationMixin, DynamoDBQueries, DynamoDBClaims, DynamoDBDispatch, DynamoDBPublication, DynamoDBEnvironmentGate, DynamoDBExecutionQuota |
| DynamoBillingCatalog | 4 | packages/cnes_infra/src/cnes_infra/billing/dynamodb_catalog.py | DynamoLateReplayMixin, DynamoPlanCatalogMixin, DynamoPendingCheckoutMixin, DynamoTenantAccountMixin |
| DynamoQuotaReservations | 3 | packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota.py | DynamoQuotaCapacityMixin, DynamoQuotaSettlementMixin, DynamoQuotaRecoveryMixin |

### Go: pacotes por D

| Pacote | tipo | Ca | Ce | I | A | D | zona | profundidade |
|---|---|---|---|---|---|---|---|---|
| internal/delta | componente | 6 | 2 | 0.25 | 0.00 | 0.75 | dor | 7.20 |
| internal/extractor | componente | 4 | 1 | 0.20 | 0.07 | 0.73 | dor | 6.67 |
| internal/audit | componente | 2 | 1 | 0.33 | 0.00 | 0.67 | dor | 5.42 |
| internal/queue | componente | 4 | 2 | 0.33 | 0.00 | 0.67 | dor | 7.47 |
| internal/secrets | componente | 2 | 1 | 0.33 | 0.00 | 0.67 | dor | 7.50 |
| internal/discover | componente | 2 | 1 | 0.33 | 0.06 | 0.61 | dor | 7.40 |
| internal/transport | componente | 1 | 1 | 0.50 | 0.00 | 0.50 | dor | 5.67 |
| internal/writer | componente | 2 | 2 | 0.50 | 0.00 | 0.50 | dor | 4.24 |
| internal/auth | componente | 2 | 2 | 0.50 | 0.06 | 0.44 | sequência | 6.71 |
| internal/rawclient | componente | 1 | 2 | 0.67 | 0.00 | 0.33 | sequência | 3.37 |
| internal/diagnose | componente | 1 | 3 | 0.75 | 0.00 | 0.25 | sequência | 22.45 |
| internal/worker | componente | 3 | 10 | 0.77 | 0.29 | 0.05 | sequência | 12.66 |
| internal/upload | componente | 2 | 4 | 0.67 | 0.29 | 0.05 | sequência | 5.45 |
| cmd/dumpagent | main | 0 | 17 | 1.00 | 0.00 | - | indefinida | 60.62 |
| cmd/shadow_extract | main | 0 | 3 | 1.00 | - | - | indefinida | - |
| cmd/spike_fb15 | main | 0 | 0 | - | - | - | indefinida | - |
| internal/apiclient | componente | 0 | 2 | 1.00 | 0.00 | 0.00 | sequência | 5.60 |
| internal/breaker | componente | 0 | 1 | 1.00 | 0.00 | 0.00 | sequência | 3.33 |
| internal/fbdriver | folha-idiomatica | 3 | 0 | 0.00 | 0.00 | - | indefinida | 1.50 |
| internal/integrity | folha-idiomatica | 2 | 0 | 0.00 | 0.00 | - | indefinida | 1.20 |
| internal/manifest | folha-idiomatica | 4 | 0 | 0.00 | 0.00 | - | indefinida | 11.36 |
| internal/obs | folha-idiomatica | 5 | 0 | 0.00 | 0.05 | - | indefinida | 3.41 |
| internal/platform | folha-idiomatica | 8 | 0 | 0.00 | 0.07 | - | indefinida | 6.59 |
| internal/service | folha-idiomatica | 1 | 0 | 0.00 | 0.00 | - | indefinida | 10.68 |

### Hotspots

| Arquivo | churn | complexidade | churn x complexidade |
|---|---|---|---|
| packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_claims.py | 29 | 112 | 3248 |
| packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_adapter.py | 31 | 100 | 3100 |
| packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_publication.py | 18 | 77 | 1386 |
| packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_codec.py | 16 | 79 | 1264 |
| packages/cnes_domain/src/cnes_domain/control_plane/entities.py | 9 | 131 | 1179 |
| apps/dump_agent_go/internal/worker/outbox_adapter.go | 9 | 104 | 936 |
| apps/dump_agent_go/internal/worker/executor.go | 11 | 71 | 781 |
| apps/central_api/src/central_api/deps.py | 26 | 29 | 754 |
| packages/cnes_domain/src/cnes_domain/ports/control_plane.py | 11 | 58 | 638 |
| apps/dump_agent_go/internal/worker/drain.go | 10 | 63 | 630 |
| apps/central_api/src/central_api/services/run_planning.py | 10 | 62 | 620 |
| apps/central_api/src/central_api/routes/billing.py | 8 | 77 | 616 |
| packages/cnes_infra/src/cnes_infra/executor/step_functions.py | 8 | 77 | 616 |
| apps/dump_agent_go/cmd/dumpagent/cmd_run.go | 10 | 58 | 580 |
| apps/data_processor/src/data_processor/orchestration/coordinator.py | 13 | 43 | 559 |
| packages/cnes_infra/src/cnes_infra/billing/dynamodb_catalog.py | 7 | 79 | 553 |
| packages/cnes_infra/src/cnes_infra/config.py | 14 | 39 | 546 |
| apps/central_api/src/central_api/routes/raw_jobs.py | 9 | 47 | 423 |
| apps/dump_agent_go/cmd/dumpagent/cmd_register.go | 6 | 70 | 420 |
| packages/cnes_domain/src/cnes_domain/orchestration/dispatch_admission.py | 4 | 105 | 420 |

### Alvos D-1, D-2 e D-3

#### D-1 (#758)

- cnes_infra.control_plane: D=0.62, zona dor, gate sim
- packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_adapter.py: profundidade 3.55, superfície 60, statements 213
- packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_claims.py: profundidade 13.41, superfície 17, statements 228
- DynamoDBControlPlane: 9 mixins
- ciclo cnes_infra.billing -> cnes_infra.control_plane: 37 imports
- ciclo cnes_infra.control_plane -> cnes_infra.billing: 20 imports

#### D-2 (#759)

- cnes_domain.orchestration: D=0.77, zona dor, gate sim
- packages/cnes_domain/src/cnes_domain/control_plane/environment_gate.py: profundidade 3.53, superfície 32, statements 113
- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_admission.py: profundidade 6.19, superfície 26, statements 161
- packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_environment_gate.py: profundidade 5.17, superfície 30, statements 155
- ciclo cnes_domain.orchestration -> cnes_domain.orchestration.source_definitions: 3 imports
- ciclo cnes_domain.orchestration.source_definitions -> cnes_domain.orchestration: 3 imports

#### D-3 (#760)

- cnes_infra.billing: D=0.30, zona sequência, gate sim
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota.py: profundidade 6.00, superfície 20, statements 120
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_capacity.py: profundidade 12.43, superfície 7, statements 87
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_items.py: profundidade 1.77, superfície 75, statements 133
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_recovery.py: profundidade 26.67, superfície 3, statements 80
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_settlement.py: profundidade 5.43, superfície 14, statements 76
- DynamoQuotaReservations: 3 mixins
- ciclo cnes_infra.billing -> cnes_infra.control_plane: 37 imports
- ciclo cnes_infra.control_plane -> cnes_infra.billing: 20 imports
