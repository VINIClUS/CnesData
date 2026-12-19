# QLT-14: relatório inicial de fitness de arquitetura

Refs #761, #726. Medido em 2026-12-19 sobre `develop` c16aa7f4 (depois do #768) com as ferramentas deste PR.
Definições e calibração: `docs/quality.md`, seção Fitness de arquitetura. A seção "Saída do
gerador" é a saída de `nightly.d/60-fitness-report.sh` (títulos rebaixados um nível); a janela
de churn de 180 dias cobre todo o histórico do repo, desde 2026-07-09 (598 commits). O resto é
análise manual.

## Resumo

- 36 componentes Python, 24 pacotes Go (3 `main`, 6 folhas `internal/*` fora de D).
- Gate de D (`fitness-main-sequence`, 8 chaves, tolerância 5): `cnes_domain` 5.45,
  `cnes_domain.control_plane` 8.06, `cnes_domain.orchestration` 24.17,
  `cnes_infra.control_plane` 38.78, `cnes_domain.billing` 48.48, `cnes_infra.billing` 71.56,
  `central_api.routes` 93.61, `cnes_domain.ports` 98.18 (score = 100*(1-D)).
- Gate de ciclos (`fitness-cycles`, 11 chaves, 115 ocorrências): 4 ciclos de runtime.
  Somando TYPE_CHECKING, `cnes_domain.billing` fecha mais 4 arestas (só relatório).
- Mixins: `DynamoDBControlPlane` 9 (o #768 tirou `DeprecatedRawQueryMixin`), `DynamoBillingCatalog` 4, `DynamoQuotaReservations` 3.
- Hotspots: os 4 primeiros são de `cnes_infra/control_plane` (`dynamodb_claims.py` 29 x 112,
  `dynamodb_adapter.py` 31 x 100, `dynamodb_publication.py`, `dynamodb_codec.py`).

## Os 5 piores componentes por D

Os quatro primeiros têm D = 1 e são minúsculos (Ca <= 3, até 2 unidades concretas). Por isso
a lista abaixo também traz os piores do gate.

| Componente | D | zona calculada | veredito | por quê |
|---|---|---|---|---|
| `central_api.serving` | 1.00 | dor | falso positivo | 1 classe concreta (`S3SignedServingAccess`) e 5 de dados; folha de adapter usada pela composição do app (Ca = 2), churn 5. É o equivalente Python da folha idiomática do Go. |
| `cnes_contracts` | 1.00 | dor | falso positivo | 11 modelos pydantic (dados, fora de A) e uma única unidade concreta, `export_all`. A estabilidade vem do versionamento de schema (drift em `ci_python_gate.sh`), não de abstração. |
| `cnes_domain.pipeline` | 1.00 | dor | falso positivo | Só `CircuitBreaker`: utilitário estável e pouco volátil (churn 4). Zona de dor só dói em componente estável que muda. |
| `cnes_infra.observability` | 1.00 | dor | falso positivo | `JsonLogFormatter` + `configure_json_stdout`, Ca = 3, churn 4. Mesmo caso: estável e não volátil. |
| `cnes_domain` (raiz) | 0.95 | dor | dor real, concentrada | Ca = 68. `types.py` e `validators.py` são núcleo de valor e são estáveis por desenho, então nessa parte é falso positivo. Mas a raiz também tem `outbox_dispatcher.py`, que importa `ports`, e `public_leads.py`/`refresh_tokens.py`, importados por `ports`: é isso que fecha o ciclo `cnes_domain <-> ports <-> control_plane`. |

Piores do gate (Ca+Ce e unidades >= 19):

| Componente | D | veredito | por quê |
|---|---|---|---|
| `cnes_domain.control_plane` | 0.92 | dor real | A = 0 com Ca = 57 e churn 44; `entities.py` é hotspot (9 x 131). Funções puras de transição são o concreto certo, mas cada mudança em `entities.py` se propaga a 57 módulos. |
| `cnes_domain.orchestration` | 0.76 | dor real | Ca = 16, 1 abstrato em 24 unidades. Contém `dispatch_admission.py` (D-2) e o ciclo com `source_definitions`. |
| `cnes_infra.control_plane` | 0.61 | dor real | Um adapter não deveria ser estável: Ca = 30 vem de `billing`, que importa `dynamodb_codec` e `dynamodb_keys` (37 pares). Tem os 4 maiores hotspots e o god-object de 9 mixins (D-1). |
| `cnes_domain.billing` | 0.52 | dor moderada | Ca = 56; os Protocols levam A a 0.33, quase na faixa da sequência. |

## Os 5 piores componentes por profundidade

| Componente | profundidade | veredito | por quê |
|---|---|---|---|
| `cnes_domain` | 2.16 | falso positivo | Smart constructors e validadores (`parse_tenant_id`, `validate_cpf`, `require_*`) são curtos por desenho; a profundidade deles é a invariante que garantem. |
| `cnes_infra.aws` | 2.64 | raso real, concentrado | `mode_canary_frames.py` exporta 21 funções, várias de uma linha (`digest`, `stamp`, `refuse`, `canonical_text`) que poderiam ser privadas. |
| `data_processor.adapters` | 2.78 | falso positivo | Os adapters montam DataFrames polars numa única expressão encadeada, e statement subconta pipeline declarativo. |
| `central_api.auth` | 2.88 | falso positivo | Superfície 8: tamanho, não forma. |
| `central_api.routes` | 3.20 | falso positivo | Handler FastAPI é função pública cujos parâmetros são `Depends` de injeção; a interface real é o OpenAPI, travado por drift. |

Módulos largos e rasos (superfície >= 20): `control_plane/dynamodb_keys.py` (0.34, superfície
62), `billing/keys.py` (0.61, 71), `billing/disabled.py` (0.70), `billing/capacity_counters.py`
(0.79) e `cnes_domain/billing/validation.py` (0.91). Os dois de chave são raso real da mesma
família de D-3: o layout de item vaza em dezenas de funções de uma linha. Parte disso é
intencional, porque a regra ast-grep `tenant-key-outside-helper` exige um helper único para a
chave. `dynamodb_quota_items.py` vem logo depois (1.77, superfície 75).

## Go

Os piores por D são `internal/delta` (0.75, Ca = 6), `internal/extractor` (0.73) e `audit`,
`queue` e `secrets` (0.67). Todos são concretos e consumidos por poucos pacotes.
- `delta`: dor moderada, porque `store.go` é hotspot (complexidade 132).
- Os demais: falso positivo provável. São provedores concretos com Ca entre 2 e 4, e as
  interfaces estão no consumidor, como o idioma pede.

As 6 folhas `internal/*` (`platform` com Ca = 8, `obs` com Ca = 5) ficam fora de D pela
calibração.

## Ligação com D-1, D-2 e D-3

- **D-1 (#758), `DynamoDBClaims`.**
  - O que a métrica pega:
    - `cnes_infra.control_plane` na zona de dor (D = 0.61, no gate, score 38.78);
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
  - O que a métrica pega: `cnes_domain.orchestration` na zona de dor (D = 0.76, score 24.17).
    `dispatch_admission.py` tem profundidade 6.19, coerente com o QLT-03 ("interface já
    razoavelmente profunda").
  - A duplicação das regras do permit, entre `control_plane/environment_gate.py` (3.53) e
    `dynamodb_environment_gate.py` (5.17), não aparece em nenhuma métrica estrutural. Quem
    decide é o teste de contrato proposto em D-2.
  - O mesmo componente tem o ciclo `orchestration <-> source_definitions` (3 + 3), que não faz
    parte de D-2 (próximos candidatos).
- **D-3 (#760), `QuotaLedger`.**
  - O D de componente não pega D-3: `cnes_infra.billing` está perto da sequência (D = 0.28,
    I = 0.66), porque um pacote instável pode ser concreto.
  - Os sinais estão em outro lugar:
    - `dynamodb_quota_items.py` com superfície 75 e profundidade 1.77;
    - a aresta `control_plane -> billing` do ciclo (20 pares; `dynamodb_quota_items` é
      importado por `dynamodb_billing`, `dynamodb_billing_fences`, `dynamodb_tenants`,
      `edge_capacity` e `edge_registration`);
    - `DynamoQuotaReservations` com 3 mixins.
  - Medida de sucesso: a chave `packages/cnes_infra/src/cnes_infra/control_plane::
    component-cycle::cnes_infra.billing` cair de 20, e a superfície de `dynamodb_quota_items`.

## Próximos candidatos

1. **Ciclo `cnes_infra.billing <-> cnes_infra.control_plane` (57 pares).** Os 37 pares de
   `billing -> control_plane` são quase todos `dynamodb_codec` e `dynamodb_keys`. Um pacote
   neutro de codec e chave DynamoDB quebraria essa direção sem mexer em D-1 ou D-3.
2. **Ciclo `cnes_domain <-> ports <-> control_plane`.**
   - `ports` importa `types`, `validators`, `public_leads` e `refresh_tokens` da raiz.
   - A raiz importa `ports` via `outbox_dispatcher.py`.
   - Tirar `outbox_dispatcher` da raiz quebra o ciclo com `ports`; `ports <-> control_plane`
     (2 + 1 pares) é o resto.
3. **Ciclo `central_api <-> central_api.routes` (25 + 8 pares).**
   - Na ida, `app.py` monta as rotas, e `deps.py` e `billing_deps.py` importam rotas dentro de
     função para montar overrides.
   - Na volta, as rotas importam `deps`, `agent_auth`, `ratelimit` e `validation_errors` da
     raiz.
   - Mover só as dependências comuns não basta, porque `deps.py` também importa rota. O ciclo
     sai invertendo a montagem: cada rota expõe o próprio override.
4. **Ciclo `orchestration <-> source_definitions` (3 + 3).** `source_catalog` registra as
   definições, e as definições importam `source_catalog`.
5. **`cnes_domain.control_plane`.** `entities.py` é o hotspot de domínio de maior
   complexidade (131).
6. **Go `internal/delta`.** `store.go` tem complexidade 132 e é importado por 6 pacotes.

## Limitações e decisões pendentes

- **Go fora do gate.** Com tolerância de 5 pontos, nenhum pacote não-main tem Ca+Ce >= 19 (o
  máximo é 13). Um ratchet Go no `nightly.d` exigiria tolerância de ~15 pontos ou contagem de
  acoplamento por arquivo. Decisão do dono.
- **Tolerância e mínimo do gate** (5 pontos, massa >= 19). Deixam 28 dos 36 componentes Python
  só no relatório. Alternativa: tolerância 10 com massa >= 9, que levaria 11 componentes ao
  gate. Decisão do dono.
- **Score sem aceite como piso.** O #762 (aceite como piso no ratchet de score) ainda não está
  no `develop`. Este gate usa o `kind scores` atual. Na base de PR, uma linha
  `fitness-main-sequence <chave> <n> <motivo>` aceita a queda se o score atual for <= n, que é
  a semântica de contagem. Depois do #762, o terceiro campo passa a ser um piso.
- **Calibração.** `NewType`/`TypeAlias` fora das unidades e dados fora do denominador de A
  estão documentados em `docs/quality.md`; o dono pode reverter qualquer um.
- **Aproximações.**
  - A profundidade conta statements, então subconta pipeline polars encadeado.
  - Mixin casa bases pelo nome da classe.
  - A complexidade dos hotspots é aproximada (não é o C901).
  - TS/web ficou fora: era opcional na primeira versão.
- **Gate de profundidade, mixins ou hotspots.** Fica para depois do D-1/D-3, quando houver uma
  linha de base pós-refatoração.

## Saída do gerador

Saída de `scripts/quality/nightly.d/60-fitness-report.sh`. Definições e calibração em
`docs/quality.md`, seção Fitness de arquitetura.

### Python: componentes por D

| Componente | Ca | Ce | Ce só TYPE_CHECKING | I | A | D | zona | gate | churn |
|---|---|---|---|---|---|---|---|---|---|
| central_api.serving | 2 | 0 | 2 | 0.00 | 0.00 | 1.00 | dor | não | 5 |
| cnes_contracts | 2 | 0 | 0 | 0.00 | 0.00 | 1.00 | dor | não | 33 |
| cnes_domain.pipeline | 2 | 0 | 0 | 0.00 | 0.00 | 1.00 | dor | não | 4 |
| cnes_infra.observability | 3 | 0 | 0 | 0.00 | 0.00 | 1.00 | dor | não | 4 |
| cnes_domain | 68 | 1 | 0 | 0.01 | 0.04 | 0.95 | dor | sim | 37 |
| cnes_domain.control_plane | 57 | 5 | 3 | 0.08 | 0.00 | 0.92 | dor | sim | 44 |
| cnes_infra | 5 | 1 | 0 | 0.17 | 0.00 | 0.83 | dor | não | 24 |
| cnes_domain.orchestration | 16 | 4 | 5 | 0.20 | 0.04 | 0.76 | dor | sim | 19 |
| cnes_infra.executor | 6 | 2 | 0 | 0.25 | 0.00 | 0.75 | dor | não | 18 |
| cnes_infra.object_store | 3 | 1 | 0 | 0.25 | 0.00 | 0.75 | dor | não | 19 |
| cnes_infra.auth | 11 | 5 | 3 | 0.31 | 0.00 | 0.69 | dor | não | 60 |
| cnes_infra.audit | 2 | 1 | 1 | 0.33 | 0.00 | 0.67 | dor | não | 19 |
| cnes_infra.control_plane | 30 | 19 | 28 | 0.39 | 0.00 | 0.61 | dor | sim | 224 |
| billing_worker | 0 | 3 | 0 | 1.00 | 0.57 | 0.57 | inutilidade | não | 8 |
| data_processor.adapters | 4 | 3 | 0 | 0.43 | 0.00 | 0.57 | dor | não | 29 |
| cnes_domain.billing | 56 | 10 | 4 | 0.15 | 0.33 | 0.52 | dor | sim | 48 |
| cnes_domain.auth | 3 | 0 | 0 | 0.00 | 0.50 | 0.50 | dor | não | 2 |
| cnes_infra.public_leads | 1 | 1 | 0 | 0.50 | 0.00 | 0.50 | dor | não | 5 |
| data_processor.pipeline | 3 | 3 | 11 | 0.50 | 0.00 | 0.50 | dor | não | 18 |
| central_api | 8 | 9 | 12 | 0.53 | 0.00 | 0.47 | sequência | não | 108 |
| cnes_infra.aws | 6 | 7 | 11 | 0.54 | 0.02 | 0.44 | sequência | não | 29 |
| data_processor.orchestration | 3 | 5 | 13 | 0.62 | 0.00 | 0.38 | sequência | não | 26 |
| data_processor.sources.bpa | 1 | 2 | 5 | 0.67 | 0.00 | 0.33 | sequência | não | 9 |
| central_api.auth | 4 | 1 | 3 | 0.20 | 0.50 | 0.30 | sequência | não | 4 |
| cnes_infra.billing | 19 | 37 | 1 | 0.66 | 0.05 | 0.28 | sequência | sim | 115 |
| cnes_infra.ingestion | 0 | 3 | 2 | 1.00 | 0.25 | 0.25 | sequência | não | 23 |
| data_processor.sources.sia | 1 | 3 | 4 | 0.75 | 0.00 | 0.25 | sequência | não | 8 |
| central_api.routes | 3 | 19 | 4 | 0.86 | 0.07 | 0.06 | sequência | sim | 132 |
| cnes_domain.ports | 24 | 6 | 12 | 0.20 | 0.82 | 0.02 | sequência | sim | 46 |
| central_api.repositories | 0 | 0 | 0 | - | - | - | indefinida | não | 16 |
| cnes_domain.contracts | 2 | 0 | 0 | 0.00 | - | - | indefinida | não | 9 |
| cnes_domain.models | 1 | 1 | 0 | 0.50 | - | - | indefinida | não | 7 |
| cnes_domain.orchestration.source_definitions | 3 | 3 | 0 | 0.50 | - | - | indefinida | não | 4 |
| cnes_domain.processing | 0 | 1 | 0 | 1.00 | 0.00 | 0.00 | sequência | não | 7 |
| data_processor | 0 | 7 | 20 | 1.00 | 0.00 | 0.00 | sequência | não | 77 |
| data_processor.migration | 0 | 1 | 4 | 1.00 | 0.00 | 0.00 | sequência | não | 8 |
| data_processor.sources | 0 | 0 | 0 | - | - | - | indefinida | não | 1 |

### Python: ciclos entre componentes

Arestas de runtime dentro de um ciclo (gate `fitness-cycles`):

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

Arestas que só fecham ciclo somando os imports de TYPE_CHECKING (só relatório):

- cnes_domain.billing -> cnes_domain: 13 imports
- cnes_domain.billing -> cnes_domain.control_plane: 10 imports
- cnes_domain.billing -> cnes_domain.ports: 3 imports
- cnes_domain.ports -> cnes_domain.billing: 4 imports

### Profundidade

Statements de implementação por ponto de superfície pública; menor é mais raso.

| Componente | profundidade | superfície | statements |
|---|---|---|---|
| cnes_domain | 2.16 | 57 | 123 |
| cnes_infra.aws | 2.64 | 219 | 579 |
| data_processor.adapters | 2.78 | 51 | 142 |
| central_api.auth | 2.88 | 8 | 23 |
| central_api.routes | 3.20 | 179 | 573 |
| cnes_infra.billing | 3.50 | 654 | 2287 |
| cnes_infra.audit | 4.00 | 7 | 28 |
| data_processor | 4.03 | 91 | 367 |
| central_api.serving | 4.12 | 8 | 33 |
| cnes_infra.executor | 4.22 | 37 | 156 |

Módulos com superfície >= 20, do mais raso:

| Módulo | profundidade | superfície | statements |
|---|---|---|---|
| packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_keys.py | 0.34 | 62 | 21 |
| packages/cnes_infra/src/cnes_infra/billing/keys.py | 0.61 | 71 | 43 |
| packages/cnes_infra/src/cnes_infra/billing/disabled.py | 0.70 | 33 | 23 |
| packages/cnes_infra/src/cnes_infra/billing/capacity_counters.py | 0.79 | 24 | 19 |
| packages/cnes_domain/src/cnes_domain/billing/validation.py | 0.91 | 54 | 49 |
| apps/data_processor/src/data_processor/migration/report.py | 0.95 | 22 | 21 |
| apps/data_processor/src/data_processor/orchestration/attempt_store.py | 1.55 | 22 | 34 |
| packages/cnes_domain/src/cnes_domain/control_plane/dispatch_start.py | 1.58 | 24 | 38 |
| packages/cnes_infra/src/cnes_infra/aws/mode_canary_frames.py | 1.63 | 67 | 109 |
| packages/cnes_infra/src/cnes_infra/billing/dynamodb_items.py | 1.69 | 77 | 130 |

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
| internal/extractor | componente | 4 | 1 | 0.20 | 0.07 | 0.73 | dor | 6.60 |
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
| apps/dump_agent_go/internal/worker/outbox_adapter.go | 10 | 104 | 1040 |
| apps/dump_agent_go/internal/worker/executor.go | 13 | 71 | 923 |
| apps/central_api/src/central_api/deps.py | 28 | 29 | 812 |
| apps/dump_agent_go/cmd/dumpagent/cmd_run.go | 12 | 58 | 696 |
| apps/dump_agent_go/internal/worker/drain.go | 11 | 63 | 693 |
| packages/cnes_domain/src/cnes_domain/ports/control_plane.py | 11 | 58 | 638 |
| packages/cnes_infra/src/cnes_infra/config.py | 16 | 39 | 624 |
| apps/central_api/src/central_api/services/run_planning.py | 10 | 62 | 620 |
| apps/central_api/src/central_api/routes/billing.py | 8 | 77 | 616 |
| packages/cnes_infra/src/cnes_infra/executor/step_functions.py | 8 | 77 | 616 |
| apps/dump_agent_go/cmd/dumpagent/cmd_register.go | 8 | 70 | 560 |
| apps/data_processor/src/data_processor/orchestration/coordinator.py | 13 | 43 | 559 |
| packages/cnes_infra/src/cnes_infra/billing/dynamodb_catalog.py | 7 | 79 | 553 |
| apps/dump_agent_go/internal/delta/store.go | 4 | 132 | 528 |
| apps/central_api/src/central_api/routes/raw_jobs.py | 9 | 47 | 423 |

### Alvos D-1, D-2 e D-3

#### D-1 (#758)

- cnes_infra.control_plane: D=0.61, zona dor, gate sim
- packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_adapter.py: profundidade 3.55, superfície 60, statements 213
- packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_claims.py: profundidade 13.41, superfície 17, statements 228
- DynamoDBControlPlane: 9 mixins
- ciclo cnes_infra.billing -> cnes_infra.control_plane: 37 imports
- ciclo cnes_infra.control_plane -> cnes_infra.billing: 20 imports

#### D-2 (#759)

- cnes_domain.orchestration: D=0.76, zona dor, gate sim
- packages/cnes_domain/src/cnes_domain/control_plane/environment_gate.py: profundidade 3.53, superfície 32, statements 113
- packages/cnes_domain/src/cnes_domain/orchestration/dispatch_admission.py: profundidade 6.19, superfície 26, statements 161
- packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_environment_gate.py: profundidade 5.17, superfície 30, statements 155
- ciclo cnes_domain.orchestration -> cnes_domain.orchestration.source_definitions: 3 imports
- ciclo cnes_domain.orchestration.source_definitions -> cnes_domain.orchestration: 3 imports

#### D-3 (#760)

- cnes_infra.billing: D=0.28, zona sequência, gate sim
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota.py: profundidade 6.00, superfície 20, statements 120
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_capacity.py: profundidade 12.43, superfície 7, statements 87
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_items.py: profundidade 1.77, superfície 75, statements 133
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_recovery.py: profundidade 26.67, superfície 3, statements 80
- packages/cnes_infra/src/cnes_infra/billing/dynamodb_quota_settlement.py: profundidade 5.43, superfície 14, statements 76
- DynamoQuotaReservations: 3 mixins
- ciclo cnes_infra.billing -> cnes_infra.control_plane: 37 imports
- ciclo cnes_infra.control_plane -> cnes_infra.billing: 20 imports
