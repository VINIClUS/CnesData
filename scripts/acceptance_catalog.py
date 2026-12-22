"""Catálogo da matriz de aceitação MIG-015 (#281): caso obrigatório -> suíte nomeada."""

from __future__ import annotations

from dataclasses import dataclass

AWS = "tests/integration/aws"
ACCEPTANCE = "tests/acceptance"
CAPABILITY = "tests/integration/aws_capability"
CUTOVER = f"{ACCEPTANCE}/test_cutover_recovery.py"
PROFILE_SUITE = f"{ACCEPTANCE}/test_aws_profile.py"
FAILURE = f"{AWS}/test_failure_recovery.py"
WAVES = f"{AWS}/test_three_wave_orchestration.py"
CROSS_TENANT = f"{AWS}/test_cross_tenant.py"
EMULATORS = "dynamodb_local and s3_integration"
_THROTTLING = "test_throttling_do_step_functions_antes_do_start_reexecuta_o_mesmo_dispatch"
SOURCE_TYPES: tuple[str, ...] = ("bpa", "cnes", "sia", "sihd")
RETAINED_SOURCES: tuple[str, ...] = ("bpa", "sia", "sihd")

AWS_ENV: tuple[tuple[str, str], ...] = (
    ("AWS_ACCESS_KEY_ID", "test"),
    ("AWS_SECRET_ACCESS_KEY", "test"),
    ("AWS_ENDPOINT_URL", "http://127.0.0.1:4566"),
    ("DYNAMODB_ENDPOINT_URL", "http://127.0.0.1:18000"),
    ("AWS_EC2_METADATA_DISABLED", "true"),
)
PHASE2_ENV: tuple[tuple[str, str], ...] = (
    ("AWS_ACCESS_KEY_ID", "test"),
    ("AWS_SECRET_ACCESS_KEY", "test"),
    ("AWS_DEFAULT_REGION", "us-east-1"),
    ("DYNAMODB_ENDPOINT", "http://127.0.0.1:18000"),
    ("S3_ENDPOINT", "http://127.0.0.1:4566"),
    ("AWS_EC2_METADATA_DISABLED", "true"),
)
FLOCI_ENV: tuple[tuple[str, str], ...] = (("FLOCI_ENDPOINT_URL", "http://127.0.0.1:4577"),)


@dataclass(frozen=True, slots=True)
class Step:
    argv: tuple[str, ...]
    paths: tuple[str, ...]
    env: tuple[tuple[str, str], ...] = ()
    junit: bool = True


@dataclass(frozen=True, slots=True)
class Case:
    case_id: str
    requirement: str
    steps: tuple[Step, ...] = ()
    gap: str | None = None
    stripe: bool = False


def pytest_step(
    *targets: str,
    marker: str | None = None,
    plugin: str | None = None,
    env: tuple[tuple[str, str], ...] = (),
) -> Step:
    """Args: targets: arquivos ou node ids; marker: expressão -m; plugin: módulo -p; env: extra.
    Returns: Passo pytest julgado pelo JUnit (testes > 0, zero skip, zero falha).
    """
    argv = ("uv", "run", "--no-build", "pytest", "-q", "-rs", "-p", "no:cacheprovider")
    argv += ("-m", marker) if marker else ()
    argv += ("-p", plugin) if plugin else ()
    paths = tuple(dict.fromkeys(target.partition("::")[0] for target in targets))
    return Step(argv=(*argv, *targets), paths=paths, env=env)


def command_step(*argv: str, paths: tuple[str, ...]) -> Step:
    """Args: argv: comando completo; paths: arquivos do repositório de que o comando depende.
    Returns: Passo julgado só pelo exit code.
    """
    return Step(argv=argv, paths=paths, junit=False)


def _emulated(*targets: str) -> Step:
    return pytest_step(*targets, marker=EMULATORS, env=AWS_ENV)


_BACKUP_GAP = (
    "Sem mecanismo de restore no produto: o backup e o PITR de 35 dias do control plane mais "
    "o versionamento dos buckets, provisionados pelo OpenTofu; o DynamoDB Local e o LocalStack "
    "fixado não emulam PITR nem restore de tabela. O restore é o exercício trimestral manual "
    "de docs/runbooks/quarterly-restore.md, que exige leitura de produção."
)
_STEP_FUNCTIONS_GAP = (
    "Execução real da máquina de estados não é emulada: o LocalStack valida a definição "
    "Standard com Map inline; StartExecution, DescribeExecution e StopExecution rodam no dublê "
    "de fronteira RecordingStepFunctionsClient com semântica Standard. O Floci 2.2.0 executa a "
    "Map, mas o ecs:runTask.sync falha com ECS.ClusterNotFoundException: rodar a task do "
    "processor exige cluster, task definition e a imagem do processor dentro do emulador."
)


def _local_mapped_cases() -> tuple[Case, ...]:
    return (
        Case(
            "aws.restart",
            "restart do processo retoma pelo control plane",
            steps=(_emulated(f"{CUTOVER}::test_reinicio_do_processo_retoma_o_run_ate_o_pointer"),),
        ),
        Case(
            "aws.full-delta",
            "cadeia FULL+DELTA até o normalizado publicado",
            steps=(
                _emulated(f"{CUTOVER}::test_delta_sobre_full_reconstroi_o_normalizado_publicado"),
                pytest_step("apps/data_processor/tests/pipeline/test_normalize_cnes_local.py"),
            ),
        ),
        Case(
            "aws.gap-full-resync",
            "gap na cadeia exige FULL e volta a publicar",
            steps=(
                _emulated(f"{CUTOVER}::test_gap_na_cadeia_exige_full_e_o_resync_volta_a_publicar"),
                pytest_step("apps/central_api/tests/services/test_delta_policy.py"),
            ),
        ),
        Case(
            "aws.stale-fence",
            "fence antigo não commita nem reclama unit",
            steps=(_emulated(f"{AWS}/test_fencing_idempotency.py"),),
        ),
        Case(
            "aws.publisher-crash",
            "crash do publisher antes e depois do CAS",
            steps=(
                _emulated(
                    f"{FAILURE}::test_falha_s3_antes_do_cas_preserva_pointer_anterior",
                    f"{FAILURE}::test_falha_audit_apos_cas_reexecuta_outbox_sem_republicar",
                    f"{FAILURE}::test_dynamodb_indisponivel_falha_fechado",
                ),
            ),
        ),
        Case(
            "aws.dashboard-pointer-only",
            "dashboard lê só o pointer ativo autorizado",
            steps=(
                _emulated(
                    f"{CROSS_TENANT}::test_url_do_envelope_entrega_o_documento_sem_cache",
                    f"{CROSS_TENANT}::test_request_nao_assina_raw_normalized_reconciliation_ou_audit",
                    f"{FAILURE}::test_serving_ausente_nao_assina_e_falha_fechado",
                ),
                pytest_step("apps/central_api/tests/routes/test_production_serving.py"),
            ),
        ),
        Case("aws.backup-restore", "restore de snapshot de serving/control plane", gap=_BACKUP_GAP),
    )


def _aws_cases() -> tuple[Case, ...]:
    return (
        Case(
            "aws.cross-tenant",
            "tenant B não lê pointer nem serving do tenant A",
            steps=(
                _emulated(
                    f"{CROSS_TENANT}::test_tenant_b_nao_le_pointer_ou_serving_do_tenant_a",
                    f"{CROSS_TENANT}::test_servico_nega_grant_a_membro_de_outro_tenant_sem_assinar",
                ),
                pytest_step(f"{CAPABILITY}/test_leadingkeys_probe.py"),
            ),
        ),
        Case(
            "aws.stale-gsi",
            "GSI stale não autoriza nem permite claim",
            steps=(
                _emulated(f"{AWS}/test_stale_gsi.py"),
                pytest_step(f"{CAPABILITY}/test_dynamodb_ttl_gsi.py"),
            ),
        ),
        Case(
            "aws.transactional-publication-outbox-replay",
            "publicação transacional e replay",
            steps=(
                pytest_step(
                    "tests/integration/test_aws_adapter_matrix.py",
                    marker=EMULATORS,
                    plugin="tests.acceptance._phase2_resources",
                    env=PHASE2_ENV,
                ),
                _emulated(
                    f"{FAILURE}::test_cas_de_pointer_concorrente_tem_um_unico_vencedor",
                    f"{FAILURE}::test_falha_audit_apos_cas_reexecuta_outbox_sem_republicar",
                ),
                pytest_step(f"{CAPABILITY}/test_dynamodb_transactions.py"),
            ),
        ),
        Case(
            "aws.executor-failure-retry",
            "falha e retry do executor sem dobrar dispatch",
            steps=(
                _emulated(
                    f"{WAVES}::test_terminal_sem_claim_retry_mantem_wave_e_avanca_dispatch",
                    f"{WAVES}::test_bind_dispatch_falha_cancela_ref_e_recovery_cria_geracao_nova",
                    f"{FAILURE}::{_THROTTLING}",
                    f"{FAILURE}::test_falha_terminal_de_unidade_de_reconcile_falha_o_run",
                    f"{FAILURE}::test_state_machine_express_ou_distributed_falha_fechado",
                    f"{FAILURE}::test_source_obrigatoria_falha_termina_o_run_failed",
                    f"{FAILURE}::test_source_opcional_falha_publica_degradado_com_missing_sources",
                    f"{AWS}/test_environment_gate_races.py",
                    f"{AWS}/test_mode_canary_runtime.py",
                ),
            ),
        ),
        Case(
            "aws.step-functions-execution",
            "executor Step Functions emulado",
            gap=_STEP_FUNCTIONS_GAP,
        ),
        Case(
            "aws.signed-serving-expiry",
            "URL de serving assinada expira",
            steps=(_emulated(f"{PROFILE_SUITE}::test_url_assinada_vencida_e_recusada_pelo_s3"),),
        ),
        Case(
            "aws.audit",
            "audit em Object Lock COMPLIANCE, idempotente",
            steps=(
                pytest_step(
                    "tests/integration/floci/test_s3_object_lock.py",
                    marker="floci",
                    env=FLOCI_ENV,
                ),
                pytest_step("apps/data_processor/tests/test_aws_audit_dispatch.py"),
                pytest_step(f"{CAPABILITY}/test_s3_retention_probe.py"),
            ),
        ),
    )


def _source_cases() -> tuple[Case, ...]:
    parity = tuple(
        Case(
            f"parity.{source}",
            f"paridade golden {source}",
            steps=(
                pytest_step(
                    f"apps/data_processor/tests/sources/{source}/test_normalize.py",
                    f"apps/data_processor/tests/sources/{source}/test_serving.py",
                ),
            ),
        )
        for source in RETAINED_SOURCES
    )
    cnes = Case(
        "parity.cnes",
        "paridade golden CNES",
        steps=(
            pytest_step("tests/integration/test_cnes_vertical_golden.py"),
            _emulated(f"{WAVES}::test_pipeline_inicia_exatamente_tres_ondas_em_ordem"),
        ),
    )
    return (cnes, *parity)


def _cutover_cases() -> tuple[Case, ...]:
    scanner = command_step(
        "uv",
        "run",
        "--no-build",
        "python",
        "scripts/check_no_legacy_runtime.py",
        "--scope",
        "full",
        paths=("scripts/check_no_legacy_runtime.py",),
    )
    return (
        Case(
            "legacy.zero-runtime",
            "scanner de legado vazio e composição sem legado",
            steps=(
                scanner,
                pytest_step(
                    f"{ACCEPTANCE}/test_no_legacy_runtime.py",
                    "apps/data_processor/tests/test_target_only_processor.py",
                    "scripts/tests/test_check_no_legacy_runtime.py",
                ),
            ),
        ),
        Case(
            "legacy.zero-write-post-cutover",
            "zero write legado pós-cutover",
            steps=(
                _emulated(
                    f"{PROFILE_SUITE}::test_rotas_de_ingestao_legada_nao_existem_mais",
                    f"{PROFILE_SUITE}::test_run_completo_so_escreve_nos_recursos_do_perfil",
                ),
            ),
        ),
        Case(
            "billing.stripe",
            "billing Stripe só quando lançado",
            stripe=True,
            steps=(pytest_step("tests/e2e/billing", marker="stripe"),),
        ),
    )


CASES: tuple[Case, ...] = (
    *_local_mapped_cases(),
    *_aws_cases(),
    *_source_cases(),
    *_cutover_cases(),
)
REQUIRED_CASE_IDS: tuple[str, ...] = (
    "aws.restart",
    "aws.full-delta",
    "aws.gap-full-resync",
    "aws.stale-fence",
    "aws.publisher-crash",
    "aws.dashboard-pointer-only",
    "aws.backup-restore",
    "aws.cross-tenant",
    "aws.stale-gsi",
    "aws.transactional-publication-outbox-replay",
    "aws.executor-failure-retry",
    "aws.step-functions-execution",
    "aws.signed-serving-expiry",
    "aws.audit",
    "parity.cnes",
    "parity.sihd",
    "parity.bpa",
    "parity.sia",
    "legacy.zero-runtime",
    "legacy.zero-write-post-cutover",
    "billing.stripe",
)
