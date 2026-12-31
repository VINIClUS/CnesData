# Aceite final do cutover (MIG-015)

> **Registro de aceite de 2026-12 (marcado em 2026-12-23).** Matriz da #281, escopo de
> 2026-12-17, arquivada em parte em 2026-12-19. Ainda valem o runner, o catálogo reduzido e
> o job `acceptance-matrix`. Release atual: [release.md](release.md) e
> [deploy](../architecture.md#deploy-target).

Matriz final de aceitação da #281, com evidência hasheada e imutável. Vale o escopo do
comentário "Scope amendment — 2026-12-17": só o perfil `aws`, casos "local" mapeados para
equivalentes AWS, Stripe como `SKIP_NOT_RELEASED` enquanto `BILLING_MODE=disabled` e `GAP`
permitido com justificativa.

A matriz roda só contra os emuladores (`dynamodb-local`, LocalStack e Floci). Não altera
pointer nem recurso de ambiente externo, e não verifica endpoint nem IAM de produção.

Código: `scripts/run_acceptance_matrix.py` (runner) e `scripts/acceptance_catalog.py`
(catálogo caso -> suíte). Suítes novas em `tests/acceptance/`.

> **Arquivada em 2026-12-19 (#757, PR #770).** A evidência hasheada da MIG-015 fica no PR #724
> (merge `251c30c1`), na #281 e no histórico do git. Saíram a suíte
> `tests/acceptance/test_retained_sources_aws.py`, o pacote `data_processor.migration` e o
> contrato `docs/fixtures/migration/equivalence-contract-v1.json`. O catálogo perdeu os casos
> `sources.<fonte>.three-waves`, e os casos `parity.*` ficaram só com a paridade golden. O
> runner e os demais casos seguem no job `acceptance-matrix`.

## Pré-condições

- `uv sync --locked --all-packages`.
- Stacks recém-criados. O caso `aws.transactional-publication-outbox-replay` provisiona os
  recursos de nome fixo de `tests/integration/test_aws_adapter_matrix.py` (plugin
  `tests.acceptance._phase2_resources`). Num stack reaproveitado ele falha fechado com
  `phase2_resources=exist action=recreate_emulators`.

```bash
docker compose -p mig015-aws --profile aws-test down -v
docker compose -p mig015-aws --profile aws-test up -d --wait dynamodb-local localstack
docker compose -p mig015-floci --profile floci down -v
docker compose -p mig015-floci --profile floci up -d --wait floci
```

As portas são as do `docker-compose.yml` (18000, 4566 e 4577), então nenhum outro stack desses
perfis pode estar no ar.

## Rodar

```bash
export TMPDIR="$HOME/.cache/acceptance-tmp" && mkdir -p "$TMPDIR"
uv run python scripts/run_acceptance_matrix.py --commit "$(git rev-parse HEAD)" \
  --profile aws --billing disabled --evidence-dir "$HOME/.cache/acceptance"
docker compose -p mig015-aws --profile aws-test down -v
docker compose -p mig015-floci --profile floci down -v
```

- `--commit` é o SHA completo e precisa ser o `HEAD` do checkout. Se não for, sai com 2
  (`commit_mismatch`).
- A árvore precisa estar limpa: `git status --porcelain --untracked-files=normal` vazio. Um
  arquivo modificado ou não rastreado, como um `conftest.py` solto, sai com 2 (`dirty_tree`)
  antes de gravar qualquer evidência.
- O `--evidence-dir` fica fora do checkout ou num caminho ignorado pelo git (`.artifacts/` está
  no `.gitignore`). Um caminho rastreável dentro do checkout sai com 2
  (`evidence_inside_checkout`), porque sujaria a árvore da execução seguinte.
- Saída: 0 se a matriz é `releasable`; 1 com algum caso `FAIL` ou sem nenhum `PASS`; 2 para
  catálogo inválido (caso ausente, ID duplicado, suíte ou teste inexistente, GAP sem
  justificativa, flag Stripe fora de `billing.`), commit divergente, árvore suja ou evidência
  já existente ou rastreável.
  No exit 2, o stderr traz uma linha `acceptance_matrix=<motivo> chave=valor`.
- Cada passo pytest roda com `--junitxml` e um `--basetemp` próprio sob `TMPDIR`. O passo só
  passa com exit 0 e um JUnit legível com testes > 0 e zero falha, erro ou skip. Um passo que
  não seleciona nada, um JUnit truncado ou um emulador fora do ar vira `FAIL`.
- A contagem vale por passo, não por alvo: num passo com vários alvos, um alvo que o marker
  deixa de fora não reprova o passo sozinho. Ao mudar o catálogo, confira com `--collect-only`
  e o marker do passo que cada alvo seleciona ao menos um teste.
- A matriz completa leva cerca de dois minutos nos emuladores locais.

## Evidência

`<evidence-dir>/<sha12>-aws-<billing>/`:

- `acceptance-matrix.json`: commit, perfil, billing, `source_types`, `releasable` e um item por
  caso (`AcceptanceCaseResult`: `case_id`, `status`, `evidence_sha256`, `duration_ms`,
  `dependency_commit`, `justification`, `log`).
- `cases/<case_id>.log`: requisito, argv, exit code e contagens do JUnit com o sha256 de cada
  passo, mais a saída. `evidence_sha256` é o sha256 desse log.
- `cases/<case_id>-<n>.xml`: JUnit de cada passo pytest.

O diretório é criado com `exist_ok=False` e o JSON com `open("x")`. Os arquivos ficam somente
leitura, e uma segunda execução no mesmo diretório sai com 2 (`evidence_exists`) sem tocar na
anterior. O runner imprime `acceptance_matrix path=... sha256=...`, que é o hash do JSON a
registrar.

## Status

| Status | Quando |
|---|---|
| `PASS` | Todos os passos do caso passaram |
| `FAIL` | Algum passo falhou, pulou teste, não selecionou nada ou deixou JUnit ilegível |
| `SKIP_NOT_RELEASED` | Só caso `billing.*` com a flag Stripe (hoje `billing.stripe`), e só com `--billing disabled`. Catálogo e resultado recusam o status fora de `billing.` |
| `GAP` | Sem mecanismo no produto; a justificativa é obrigatória no catálogo |

`releasable` exige ao menos um caso `PASS` e zero `FAIL`. Um `GAP` não bloqueia, mas aparece
explícito no JSON e no registro da issue. Uma matriz só com `GAP` e `SKIP_NOT_RELEASED` não é
`releasable`.

## Caso -> suíte

Prefixos: `aws/` = `tests/integration/aws/`, `acc/` = `tests/acceptance/`,
`cap/` = `tests/integration/aws_capability/`. As suítes de emulador rodam com
`-m "dynamodb_local and s3_integration"`.

| Caso | Requisito da #281 | Suítes |
|---|---|---|
| `aws.restart` | restart (local) | `acc/test_cutover_recovery.py::test_reinicio_do_processo_retoma_o_run_ate_o_pointer` |
| `aws.full-delta` | full/delta (local) | `acc/test_cutover_recovery.py::test_delta_sobre_full_reconstroi_o_normalizado_publicado`; `apps/data_processor/tests/pipeline/test_normalize_cnes_local.py` |
| `aws.gap-full-resync` | gap -> full resync (local) | `acc/test_cutover_recovery.py::test_gap_na_cadeia_exige_full_e_o_resync_volta_a_publicar`; `apps/central_api/tests/services/test_delta_policy.py` |
| `aws.stale-fence` | stale fence (local) | `aws/test_fencing_idempotency.py` |
| `aws.publisher-crash` | crash do publisher (local) | `aws/test_failure_recovery.py`: falha S3 antes do CAS, falha de audit após o CAS, DynamoDB fora do ar |
| `aws.dashboard-pointer-only` | dashboard pointer-only autorizado (local) | `aws/test_cross_tenant.py`: envelope e prefixos não serving; `aws/test_failure_recovery.py`: serving ausente; `apps/central_api/tests/routes/test_production_serving.py` |
| `aws.backup-restore` | backup/restore (local) | GAP |
| `aws.cross-tenant` | cross-tenant | `aws/test_cross_tenant.py::test_tenant_b_nao_le_pointer_ou_serving_do_tenant_a` e `::test_servico_nega_grant_a_membro_de_outro_tenant_sem_assinar`; `cap/test_leadingkeys_probe.py` |
| `aws.stale-gsi` | GSI stale | `aws/test_stale_gsi.py`; `cap/test_dynamodb_ttl_gsi.py` |
| `aws.transactional-publication-outbox-replay` | publicação transacional e outbox replay | `tests/integration/test_aws_adapter_matrix.py` (plugin de provisionamento); `aws/test_failure_recovery.py`: CAS concorrente e replay do outbox; `cap/test_dynamodb_transactions.py` |
| `aws.executor-failure-retry` | executor failure/retry | `aws/test_three_wave_orchestration.py`: retry e bind falho; `aws/test_failure_recovery.py`: throttling, falha terminal, máquina Express/Distributed, fonte obrigatória e opcional; `aws/test_environment_gate_races.py`; `aws/test_mode_canary_runtime.py` |
| `aws.step-functions-execution` | três ondas "via executor" | GAP |
| `aws.signed-serving-expiry` | serving assinado expira | `acc/test_aws_profile.py::test_url_assinada_vencida_e_recusada_pelo_s3` |
| `aws.audit` | audit | `tests/integration/floci/test_s3_object_lock.py` (`-m floci`); `apps/data_processor/tests/test_aws_audit_dispatch.py`; `cap/test_s3_retention_probe.py` |
| `parity.cnes` | paridade golden/shadow | `tests/integration/test_cnes_vertical_golden.py`; `aws/test_three_wave_orchestration.py::test_pipeline_inicia_exatamente_tres_ondas_em_ordem`; o contrato de equivalência v1 foi arquivado (#757) |
| `parity.sihd`, `parity.bpa`, `parity.sia` | paridade golden/shadow SIHD/BPA/SIA | `apps/data_processor/tests/sources/<fonte>/test_normalize.py` e `test_serving.py`; o shadow contra o oráculo congelado foi arquivado (#757) |
| `sources.sihd.three-waves`, `sources.bpa.three-waves`, `sources.sia.three-waves` | SIHD/BPA/SIA em DynamoDB+S3+executor por três ondas até o pointer ativo | arquivados em 2026-12-19 (#757); evidência no PR #724 |
| `legacy.zero-runtime` | zero legado | `scripts/check_no_legacy_runtime.py --scope full` (exit code); `acc/test_no_legacy_runtime.py`; `apps/data_processor/tests/test_target_only_processor.py`; `scripts/tests/test_check_no_legacy_runtime.py` |
| `legacy.zero-write-post-cutover` | zero write legado pós-cutover | `acc/test_aws_profile.py`: rotas de ingestão aposentadas dão 404 e um run completo, com outbox e leitura do dashboard, só escreve na tabela e nos buckets do perfil, em chaves do tenant |
| `billing.stripe` | Stripe só quando lançado | `tests/e2e/billing` (`-m stripe`); `SKIP_NOT_RELEASED` com `--billing disabled` |

O que as suítes novas provam:

- **Três ondas (arquivado em 2026-12-19, #757).** O raw de cada fonte sai do contrato
  `docs/fixtures/migration/equivalence-contract-v1.json` e passa pelo `raw_ingestion` real.
  O run é planejado pelo `run_planning` e cada unidade roda no unit handler com o registry e
  os stage processors reais. A sequência de ondas é exatamente normalize, reconcile e
  materialize, o run termina `PUBLISHED` e o pointer ativo aponta para o run.
- **Paridade (arquivado em 2026-12-19, #757).** O serving publicado é lido pelo caminho do
  dashboard (grant do pointer ativo e GET da URL assinada no LocalStack) e comparado métrica a
  métrica com o oráculo congelado pelas regras do contrato v1. Só `MIG010-RUN-ID` e
  `MIG010-GENERATED-AT` podem explicar uma diferença.
- **Agregado do MIG-010.** É referenciado pelo hash publicado na
  [#276](https://github.com/VINIClUS/CnesData/issues/276#issuecomment-6103550483) e não é
  reexecutado (o script de shadow histórico não existe mais).
- **Restart.** Depois da primeira onda, um processo novo (sessão, composições e adapters
  novos sobre os mesmos recursos) retoma pelo control plane até o pointer. Nenhuma unidade
  reexecuta.
- **FULL+DELTA e gap.** Usam o `raw_ingestion` real no DynamoDB Local:
  - um DELTA com `sequence` saltada termina `FAILED_FINAL` com `RAW_RESYNC_SEQUENCE_GAP`;
  - o marcador bloqueia o DELTA seguinte com `AGENT_RESYNC_REQUIRED`;
  - um FULL novo é aceito, e o run publica o normalizado reconstruído sobre ele.
- **URL expirada.** Assinada com o relógio do signer recuado além do TTL, a URL recebe
  `403 Request has expired` do LocalStack. A URL fresca, no controle positivo, recebe 200.
- **Membership no serviço.** `serving_access.grant`, chamado direto e sem o middleware, nega
  o membro de outro tenant com `membership_denied` antes de assinar. O membro, no controle
  positivo, recebe a assinatura só da chave de serving do run ativo. Assim a checagem do
  serviço não depende da repetição no middleware.

## GAPs

- `aws.backup-restore`: o produto não tem mecanismo de restore.
  - O backup é o PITR de 35 dias do control plane mais o versionamento dos buckets, ambos do
    OpenTofu.
  - O DynamoDB Local e o LocalStack fixado não emulam PITR nem restore de tabela.
  - O restore é o exercício trimestral manual de [quarterly-restore.md](quarterly-restore.md),
    que exige leitura de produção.
- `aws.step-functions-execution`: a execução real da máquina de estados não é emulada.
  - O LocalStack valida a definição Standard com Map inline.
  - `StartExecution`, `DescribeExecution` e `StopExecution` rodam no dublê de fronteira
    `RecordingStepFunctionsClient`, com semântica Standard.
  - No Floci 2.2.0, a sonda de 2026-12-17 criou a máquina `standard_inline_ecs.json` e iniciou
    uma execução. A Map rodou, mas o `ecs:runTask.sync` falhou com
    `ECS.ClusterNotFoundException`. Executar a task do processor exigiria cluster, task
    definition e a imagem do processor dentro do emulador.
  - O passo de três ondas do CNES em `parity.cnes` é `PASS` com esse dublê, e este GAP fica
    registrado à parte. Os casos `sources.<fonte>.three-waves` foram arquivados (#757).

## Stripe

Com o billing lançado, rode a matriz com `--billing stripe` no ambiente de test clock. O caso
`billing.stripe` executa `tests/e2e/billing -m stripe` e precisa do mesmo ambiente de
`.github/workflows/stripe-billing-e2e.yml`:

- `RUN_STRIPE_E2E=1`;
- `STRIPE_TEST_SECRET_KEY`, `STRIPE_TEST_PRICE_ID` e `STRIPE_TEST_WEBHOOK_SECRET` (de
  `stripe listen --print-secret`);
- `DYNAMODB_ENDPOINT_URL`.

Enquanto `BILLING_MODE=disabled`, o caso é `SKIP_NOT_RELEASED` e não bloqueia o fechamento.

## CI

O job `acceptance-matrix` de `.github/workflows/ci.yml` roda a mesma matriz com
`--billing disabled`, em stacks novos. Ele imprime o JSON e o sha256 da matriz no log e não é
check obrigatório: o ruleset não muda. Os testes do runner rodam no `lint-test-coverage`.
Depois da matriz, o mesmo job roda contra o DynamoDB Local as suítes de billing, projeção do
Stripe e auth do agente. A evidência do registro final é a execução local no head final.

## Registrar na #281

> **Histórico.** A matriz MIG-015 foi arquivada em 2026-12-19 (#757, PR #770), e a evidência da
> #281 é a do PR #724. Uma execução depois dessa data roda o catálogo reduzido e não é evidência
> da #281: não comente na #281 com ela, mesmo que o JSON traga `"issue": 281`.

Comentar na #281 com `Refs`, nunca com palavra de fechamento. Não publicar ID de conta, ARN,
object key de produção nem URL assinada.

```markdown
## MIG-015 — matriz final de aceitação

- SHA testado: `<sha>` (PR #<n>, head `<sha>`)
- Release em produção: `prod/2026-12-17.4`
- Matriz: `<evidence-dir>/<sha12>-aws-disabled/acceptance-matrix.json`,
  sha256 `<hash>`, `releasable=true`
- Snapshot MIG-013: <link do comentário da #279> (URI e hash publicados lá)
- Agregado shadow MIG-010: <link do comentário da #276> (hash publicado lá)

| Caso | Status | evidence_sha256 |
|---|---|---|
| ... | ... | ... |

GAPs: `aws.backup-restore`, `aws.step-functions-execution` (justificativas no JSON).
Stripe: `SKIP_NOT_RELEASED` (`BILLING_MODE=disabled`).
Decisão de release: <decisão>.
```
