import json
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest

from tests.production.infra._athena_contracts import FIXTURES, MANIFEST_PATH, POLICIES, REPO_ROOT
from tests.production.infra._athena_root_plan import (  # noqa: F401
    Node,
    fixture_scheduled_plan,
)
from tests.production.infra.conftest import require_tool

type Report = list[Node]
type Conftest = Callable[..., tuple[int, Report]]

PRODUCT_COST = "cost_over_limit scope=product scenario={} total_usd=8.01 limit_usd=8.00"
AGGREGATE_COST = "cost_over_limit scope=aggregate scenario={} total_usd=15.01 limit_usd=15.00"
WAF_UNGATED = "waf_unbound_exposure line=waf_dedicated reason=activation_gate_incomplete"
REJECTIONS = {
    "nat_gateway.json": [
        "forbidden_resource reason=nat_gateway type=aws_nat_gateway address=aws_nat_gateway.main"
    ],
    "load_balancer.json": [
        "forbidden_resource reason=load_balancer type=aws_lb address=aws_lb.main"
    ],
    "rds.json": [
        "forbidden_resource reason=database type=aws_db_instance address=aws_db_instance.main"
    ],
    "container_insights.json": [
        "forbidden_resource reason=container_insights type=aws_ecs_cluster "
        "address=aws_ecs_cluster.processor"
    ],
    "regiao_fora_de_us_east_2.json": [
        "forbidden_region region=us-west-2 type=aws_s3_bucket address=aws_s3_bucket.west"
    ],
    "cognito_plus.json": [
        "forbidden_resource reason=paid_plan type=aws_cognito_user_pool "
        "address=aws_cognito_user_pool.main"
    ],
    "tabela_global.json": [
        "forbidden_resource reason=global_table_replica type=aws_dynamodb_table "
        "address=aws_dynamodb_table.main"
    ],
    "custo_produto_acima_de_8.json": [PRODUCT_COST.format(s) for s in ("min", "base", "max")],
    "custo_agregado_acima_de_15.json": [AGGREGATE_COST.format(s) for s in ("min", "base", "max")],
}

FORBIDDEN = {
    "redshift.json": ("data_warehouse", "aws_redshift_cluster", "aws_redshift_cluster.main"),
    "opensearch.json": ("search", "aws_opensearch_domain", "aws_opensearch_domain.main"),
    "elasticache.json": ("cache", "aws_elasticache_cluster", "aws_elasticache_cluster.main"),
    "replicacao_s3.json": (
        "s3_replication",
        "aws_s3_bucket_replication_configuration",
        "aws_s3_bucket_replication_configuration.main",
    ),
    "alb.json": ("load_balancer", "aws_alb", "aws_alb.main"),
    "elb_classico.json": ("load_balancer", "aws_elb", "aws_elb.main"),
    "aurora.json": ("database", "aws_rds_cluster", "aws_rds_cluster.main"),
    "shield_advanced.json": (
        "paid_plan",
        "aws_shield_subscription",
        "aws_shield_subscription.main",
    ),
    "athena_capacity_reservation.json": (
        "paid_plan",
        "aws_athena_capacity_reservation",
        "aws_athena_capacity_reservation.main",
    ),
    "lambda_provisioned_concurrency.json": (
        "paid_plan",
        "aws_lambda_provisioned_concurrency_config",
        "aws_lambda_provisioned_concurrency_config.main",
    ),
}
REJECTIONS |= {
    name: [f"forbidden_resource reason={reason} type={kind} address={address}"]
    for name, (reason, kind, address) in FORBIDDEN.items()
}
REJECTIONS["precondicao_sem_bloqueio.json"] = ["precondition_without_blocking line=gated"]
REJECTIONS["exposicao_sem_bloqueio_de_ativacao.json"] = [
    "exposure_requires_activation_block line=gated"
]
REJECTIONS["manifesto_sem_waf.json"] = ["waf_line_missing line=waf_dedicated"]
REJECTIONS["waf_sem_evidencia_pendente.json"] = [WAF_UNGATED]
REJECTIONS["waf_com_bloqueio_consultivo.json"] = [WAF_UNGATED]
REJECTIONS["waf_verificada_sem_link.json"] = ["evidence_without_link line=waf_dedicated"]
REJECTIONS["waf_verificada_com_link_invalido.json"] = ["evidence_without_link line=waf_dedicated"]
REJECTIONS["regiao_em_modulo.json"] = [
    "forbidden_region region=us-west-2 type=aws_s3_bucket address=module.child.aws_s3_bucket.west"
]
REJECTIONS["regiao_sem_constante.json"] = [
    "forbidden_region region=unset type=aws_s3_bucket address=aws_s3_bucket.dynamic"
]

PROTECTED = "protected_change type={} address={} actions={}"
REJECTIONS["protegido_cognito_removido.json"] = [
    PROTECTED.format(
        "aws_cognito_user_pool", "module.cognito.aws_cognito_user_pool.this", "delete"
    ),
    PROTECTED.format(
        "aws_cognito_user_pool_client",
        "module.cognito.aws_cognito_user_pool_client.dashboard",
        "delete",
    ),
    PROTECTED.format(
        "aws_cognito_user_pool_domain", "module.cognito.aws_cognito_user_pool_domain.this", "delete"
    ),
]
REJECTIONS["protegido_substituicao.json"] = [
    PROTECTED.format("aws_s3_bucket", "module.data_buckets.aws_s3_bucket.audit", "delete,create"),
    PROTECTED.format(
        "aws_dynamodb_table",
        "module.control_plane.aws_dynamodb_table.control_plane",
        "create,delete",
    ),
]
EXPOSED = {
    "bucket_publico.json": (
        ("bpa_disabled", "aws_s3_bucket_public_access_block", "data"),
        ("bpa_disabled", "aws_s3_bucket_public_access_block", "audit"),
        ("public_acl", "aws_s3_bucket_acl", "data"),
        ("public_acl", "aws_s3_bucket_acl", "explicita"),
        ("public_acl", "aws_s3_bucket", "legado"),
        ("public_policy", "aws_s3_bucket_policy", "data"),
        ("public_policy", "aws_s3_bucket_policy", "transporte"),
        ("public_policy", "aws_s3_bucket_policy", "org_curinga"),
        ("public_policy", "aws_s3_bucket_policy", "org_se_existir"),
        ("public_policy", "aws_s3_bucket_policy", "org_negada"),
        ("public_policy", "aws_s3_bucket_policy", "org_interrogacao"),
    ),
    "ingress.json": (
        ("ingress", "aws_security_group", "tasks"),
        ("ingress", "aws_vpc_security_group_ingress_rule", "https"),
        ("ingress", "aws_security_group_rule", "legacy"),
        ("ingress", "aws_default_security_group", "this"),
    ),
    "cloudfront_pago.json": (
        ("cloudfront_dedicated_ip", "aws_cloudfront_distribution", "web"),
        ("cloudfront_origin_shield", "aws_cloudfront_distribution", "web"),
        ("paid_cloudfront", "aws_cloudfront_monitoring_subscription", "web"),
        ("paid_cloudfront", "aws_cloudfront_realtime_log_config", "web"),
    ),
    "imagem_mutavel.json": (
        ("mutable_image_tag", "aws_ecr_repository", "processor"),
        ("image_without_digest", "aws_ecs_task_definition", "processor"),
        ("image_without_digest", "aws_ecs_task_definition", "digest_curto"),
    ),
}
FREE_PLAN_INELIGIBLE = {
    "aws_cloudfront_cache_policy": ("custom",),
    "aws_cloudfront_response_headers_policy": ("custom",),
    "aws_cloudfront_origin_request_policy": ("custom",),
    "aws_cloudfront_key_value_store": ("edge",),
    "aws_cloudfront_continuous_deployment_policy": ("staging",),
    "aws_cloudfront_field_level_encryption_config": ("fle",),
    "aws_wafv2_rule_group": ("own",),
    "aws_cloudfront_distribution": (
        "politica_propria",
        "headers_proprios",
        "origem_propria",
        "legado",
        "realtime",
        "criptografia",
        "logs",
        "comportamentos",
        "ordenado_proprio",
    ),
    "aws_wafv2_web_acl": (
        "grupo_proprio",
        "parceiro",
        "bot_control",
        "atp",
        "acfp",
        "seis_regras",
        "rule_json",
    ),
}
EXPOSED["cloudfront_fora_do_free.json"] = tuple(
    ("free_plan_ineligible", kind, label)
    for kind, labels in FREE_PLAN_INELIGIBLE.items()
    for label in labels
)
REJECTIONS |= {
    name: [
        f"forbidden_resource reason={reason} type={kind} address={kind}.{label}"
        for reason, kind, label in entries
    ]
    for name, entries in EXPOSED.items()
}
REJECTIONS["segredo_por_nome.json"] = [
    "secret_literal type=aws_lambda_function address=aws_lambda_function.main "
    "key=environment.0.variables.DB_PASSWORD",
    "secret_literal type=aws_ecs_task_definition address=aws_ecs_task_definition.processamento "
    "key=container_definitions.0.environment.DB_PASSWORD",
]


@pytest.fixture(name="conftest", scope="module")
def fixture_conftest() -> Conftest:
    executable = require_tool("conftest")

    def run(*targets: str | Path, extra: tuple[str, ...] = ()) -> tuple[int, Report]:
        assert (POLICIES / "cnesdata.rego").is_file(), "policy_missing"
        command = [
            executable,
            "test",
            *map(str, targets),
            "--policy",
            str(POLICIES),
            "--output",
            "json",
            "--no-color",
            *extra,
        ]
        done = subprocess.run(  # noqa: S603
            command, check=False, capture_output=True, cwd=REPO_ROOT, text=True
        )
        assert done.returncode in {0, 1}, f"conftest_error stderr={done.stderr!r}"
        return done.returncode, json.loads(done.stdout)

    return run


def _messages(report: Report) -> list[str]:
    return sorted(item["msg"] for entry in report for item in entry.get("failures") or [])


def test_politica_usa_package_main_para_o_comando_da_issue() -> None:
    assert (POLICIES / "cnesdata.rego").is_file(), "policy_missing"
    text = (POLICIES / "cnesdata.rego").read_text(encoding="utf-8")
    assert text.startswith("package main\n") or "\npackage main\n" in text
    assert "import rego.v1" not in text


@pytest.mark.parametrize("name", sorted(path.name for path in (FIXTURES / "accepted").glob("*")))
def test_fixture_aceita_passa_na_politica(conftest: Conftest, name: str) -> None:
    code, report = conftest(FIXTURES / "accepted" / name)
    assert (code, _messages(report)) == (0, [])
    assert sum(entry["successes"] for entry in report) >= 1


def test_comando_da_issue_ignorando_rejeitadas_sai_zero(conftest: Conftest) -> None:
    code, report = conftest(FIXTURES, extra=("--ignore", "rejected"))
    assert code == 0
    assert _messages(report) == []
    assert len(report) == len(list((FIXTURES / "accepted").glob("*.json")))


@pytest.mark.parametrize("name", sorted(REJECTIONS))
def test_fixture_rejeitada_falha_com_mensagem_exata(conftest: Conftest, name: str) -> None:
    code, report = conftest(FIXTURES / "rejected" / name)
    assert code == 1
    assert _messages(report) == sorted(REJECTIONS[name])


def test_todas_as_fixtures_rejeitadas_estao_cobertas() -> None:
    names = {path.name for path in (FIXTURES / "rejected").glob("*.json")}
    assert names == set(REJECTIONS)


def test_plan_mockado_vivo_da_raiz_nao_tem_falhas(
    conftest: Conftest, scheduled_plan: Node, tmp_path: Path
) -> None:
    target = tmp_path / "plano-vivo.json"
    target.write_text(json.dumps(scheduled_plan), encoding="utf-8")
    code, report = conftest(target)
    assert (code, _messages(report)) == (0, [])
    assert sum(entry["successes"] for entry in report) >= 1


def test_manifest_real_passa_na_politica(conftest: Conftest) -> None:
    code, report = conftest(MANIFEST_PATH)
    assert (code, _messages(report)) == (0, [])
    assert sum(entry["successes"] for entry in report) >= 1
