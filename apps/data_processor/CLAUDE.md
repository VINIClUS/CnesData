# data_processor — Transform & persist worker

## Executive Summary

Worker que compõe só o perfil `PROFILE=aws` (DynamoDB, S3, Step Functions).
Qualquer outro valor, inclusive ausente, falha fechado: loga `profile_required profile=<valor>` e sai com 1.
Executa por fonte normalize → reconcile → materialize sobre o raw e publica os
documentos de serving.

## Role

**Central worker**. Stateless entre execuções; o estado vive no control plane
do perfil (DynamoDB).

## Functionalities

- Três modos (`run-unit`, `recover-once`, `dispatch-outbox-once`), com seleção/validação
  pura antes de I/O; `build_aws_unit_runtime` ou
  `build_aws_recovery_runtime` ou `build_aws_audit_runtime` +
  `run_aws_entrypoint(invocation, runtime)`.
- Unidade usa o envelope completo de sete variáveis, sem argumentos. `recover-once`
  rejeita qualquer chave desse envelope, inclusive vazia; batch 100 e lease/deadline 3600.
  Recovery compõe coordenador/publisher, sem registry, stage processor, worker ou audit sink.
- `dispatch-outbox-once` rejeita qualquer chave do envelope e aceita somente região, tabela,
  bucket de audit e retenção positiva. Compõe apenas control plane e sink Object Lock, executa
  uma página de 100 eventos e usa deadline fixo de 60 segundos.
- Após validar modo/settings (e billing somente em `run-unit`/`recover-once`), um único
  `DeadlinePolicy` cobre logging,
  telemetria, Session, composição, execução e diagnóstico. Unidade usa `LEASE_SECONDS`;
  recovery usa 3600. O watchdog agenda o timer
  principal em `D-0.1`, o fallback em `0.1` e encerra com exit 3; o evento de expiração é
  best-effort e não pode atrasar o fallback. Sucesso e erro normal desarmam o timer.
- Confere o SHA-256 da entrada em BPA (`sources/bpa/contract.py`) e SIA
  (`sources/sia/contract.py`). CNES local, CNES nacional e SIHD leem o objeto direto do store
- CNES nacional pelo contrato raw DATASUS (`sources/cnes/normalize_nacional.py`)

## Objectives

- Escrita só no control plane e no object store do perfil
- Zero cross-tenant leak (tenant vem do perfil/envelope do task, nunca de fila global)
- Integridade verificável quando `sha256` vem do edge agent

## Limitations

- **Não faz extract** — só consome metadata/artefatos já produzidos
- **Não aplica regras de auditoria** — publica serving; regras rodam em
  serviço externo
- **Não tem UI** — cada execução roda um modo e termina; monitorado via logs + OTel
- **Não conecta ao Firebird** — totalmente desacoplado das fontes
- **Não orquestra jobs** — só executa; `central_api` decide prioridade/fila

## Requirements

**Runtime deps (apps/data_processor/pyproject.toml):** só `cnes-infra[etl]`; `cnes_domain`,
`cnes_contracts`, `polars` e `boto3` chegam por ela.

**Env vars:**

| Var | Obrigatória | Descrição |
|---|---|---|
| `PROFILE` | sim | `aws`; ausente/outro valor sai com 1 (`profile_required`) |
| `AWS_*` | sim | Recursos e envelope do task: ver `.env.example` (seção Perfil aws) |
| `PROD_CANARY_BINDING` | não | JSON do binding sintético do canary; só em `recover-once` (fase `recovery`/`readiness`) |
| `PROD_CANARY_AUDIT_OBSERVE` | não | JSON com `event_ids`, `owner_sha256` e `record_sha256`; o `dispatch-outbox-once` loga os eventos canary da página e os ids ausentes |

## Module Map

| Arquivo | Responsabilidade |
|---|---|
| `src/data_processor/main.py` | Entrypoint síncrono; só `aws`, fail-closed nos demais |
| `src/data_processor/aws_entrypoint.py` | Seleção pura de invocação e execução única do modo validado |
| `src/data_processor/aws_composition.py` | Factories AWS separadas de unidade e recuperação |
| `src/data_processor/processor_wiring.py` | Registry de fontes e política de publicação compartilhados |
| `src/data_processor/deadline.py` | Watchdog daemon com saída dura dentro do orçamento |
| `src/data_processor/sources/cnes/cnes_local_adapter.py` | Parquet CNES raw → DataFrame canônico |
| `src/data_processor/sources/sihd/sihd_local_adapter.py` | Parquet SIHD/AIH → canônico |
| `src/data_processor/sources/bpa/bpa_adapter.py` | Transformações Polars puras do raw `S_PRD` (sem lookup SQL) |
| `src/data_processor/sources/sia/sia_adapter.py` | `canonicalize_apa` / `canonicalize_bpi` + `map_*_to_fato` legado |
| `src/data_processor/sources/sia/sia_dim_sync.py` | `build_reference_sigtap` / `build_reference_municipio` (Polars puro, sem SQL) |
| `src/data_processor/sources/sia/` | `normalize_sia` / `reconcile_sia` / `materialize_sia` — plugin Parquet SIA_LOCAL |
| `src/data_processor/sources/cnes/contract.py` | Colunas opcionais do estabelecimento (`ESTABELECIMENTO`, `TIPO_UNIDADE`) |
| `src/data_processor/sources/cnes/normalize_local.py` | `normalize_cnes_local` — reconstrói FULL+DELTA |
| `src/data_processor/sources/cnes/normalize_nacional.py` | `normalize_cnes_nacional` — raw FULL único |
| `src/data_processor/sources/cnes/reconcile.py` | `reconcile_cnes` — precedência LOCAL/NACIONAL |
| `src/data_processor/sources/cnes/serving.py` | `materialize_cnes` — serving JSON agregado |
| `src/data_processor/pipeline/delta_reconstruction.py` | `reconstruct_from_deltas` — CDC por natural key |
| `src/data_processor/pipeline/serving_document.py` | `render_serving_document` — JSON canônico, comum às fontes |
| `src/data_processor/sources/bpa/` | Plugin BPA: `normalize_bpa`, `reconcile_bpa`, `materialize_bpa` |
| `src/data_processor/sources/sihd/contract.py` | Layout, colunas, domínios |
| `src/data_processor/pipeline/serving_pii.py` | Pós-condição de PII no `put` de todo serving |
| `src/data_processor/sources/sihd/normalize.py` | `normalize_sihd` (FULL+DELTA) |
| `src/data_processor/sources/sihd/reconcile.py` | `reconcile_sihd` (join por AIH) |
| `src/data_processor/sources/sihd/serving.py` | `materialize_sihd` (sem PII) |

## Gotchas

- **Saídas AWS:** 0 sucesso/deferred; 1 falha operacional (inclusive `RecoveryFailed`);
  2 configuração terminal; 3 deadline. Preflight inválido retorna 2 sem logging/telemetria
  ou Session. Falha após preflight emite JSON dentro do mesmo deadline.
- **Deadline AWS:** `main` arma o watchdog após validação pura, antes do bootstrap.
  O `os._exit(3)` não executa `finally`, `atexit` nem flush de telemetria; a
  observabilidade de `processor_deadline_exceeded` é best-effort.

- **Alocador do Polars:** a imagem define `_RJEM_MALLOC_CONF=dirty_decay_ms:100,muzzy_decay_ms:0`
  porque o padrão do Polars retém páginas já liberadas e, com 600 mil linhas de BPA sintético em
  container de 512 MB, 6 de 12 execuções morriam por memória; medições no PR citado na issue #918.

- **Sem perfil legado:** `PROFILE` ausente, `legacy` ou `vps` não sobe worker
  nenhum. Um container sem `PROFILE` reinicia em loop se o compose o mantiver
  (`restart`), então remova o serviço junto.
- **Leitura da entrada:** `ObjectStorePort.open` (S3 `get_object`). BPA e SIA leem o objeto
  inteiro em memória, conferem o SHA-256 e descompactam gzip.
- **Delta (CDC) no CNES local, BPA e SIHD:** base FULL mais deltas com `_op ∈ {I,U,D}`, aplicados
  por natural key (`delta_reconstruction.reconstruct_from_deltas`), alinhado com
  `delta/profiles.go` do Edge. CNES nacional e SIA são só FULL, e o Edge hoje só envia FULL fora
  do CNES. `_op` ausente ou inválido em BPA e SIHD → `invalid_cdc_op`; identidade repetida no
  CNES local → `delta_identity_repeated`.
- **BPA raw é `S_PRD`, não `BPA_*_LINHAS`:** o GDB real tem uma tabela única
  separada pelo Edge em `PRD_ORG='BPI'`→BPA_I e resto→BPA_C (origem ≠ `BPA`
  vira `origem_divergente`); introspecção em
  `apps/data_processor/tests/fixtures/bpa/fixture-manifest.json`. PII de
  paciente é descartada em `prepare_raw`; `prd_cnsmed` só vira o booleano
  `tem_cns_profissional` — nenhum CNS/CPF chega ao normalizado ou ao serving.
- **SIHD PII sai no normalize:** `_canonicalize` projeta só as colunas da
  allow-list (`*_SOURCE_SCHEMA` em `sources/sihd/contract.py`).
- **PII no serving é barrada por nome de campo** em toda fonte, antes do `put`
  (`pii_field_in_serving`; `PII_DENY_LIST` vive em `pipeline/serving_pii.py`). Única
  exceção: contagens inteiras em `divergence_counts` do CNES, chaveadas pelo campo.
- **Colunas SIHD homônimas enganam (#295):** no SIHD2 real `AH_DIAG_SEC` é legado
  (`'0000'`) e `AH_PACIENTE_MUN_ORIGEM` é sempre NULL; `DIAG_SEC` vem de
  `AH_DIAG_SEC_1` e `PACIENTE_MUN_ORIGEM` de `AH_PACIENTE_LOGR_MUNICIPIO`. `AH_IDENT`
  tem zero à esquerda (`'01'`). Ver `docs/data-dictionary-sihd-hospital.md`.
- **Identidade da AIH é `(COMPETENCIA, OE_GESTOR, SEQ = SEQ_PRINC)`, não
  `NUM_AIH`:** é a chave CDC da internação e o join internação × procedimento
  em `reconcile_sihd`. A chave CDC de procedimento acrescenta `INDX` (sem ele,
  procedimentos da mesma AIH colapsam). `NUM_AIH` só compõe o `SIHD_KEY`.
- **Delta SIHD com `_op` fora de I/U/D é rejeitado:** `invalid_cdc_op op=...`
  antes da reconstrução (o FULL base não é checado).
- **SIA raw usa os nomes reais dos DBFs SIASUS** (`prd_*`/`apa_*`, `bpi_*`,
  datas `AAAAMMDD` em texto); `quantidade` = `*_qt_p`, valor APAC = `prd_vl_a`.
  O Parquet do Edge em `tests/fixtures/sia/edge_golden/` é o contrato
  verificado pelos dois lados; ver `docs/data-dictionary-sia.md`.

Ciclo da run: [run-saga.md](../../docs/architecture/run-saga.md).

Histórico de fases (T12/T13, P2, P3): `CHANGELOG.md`.
