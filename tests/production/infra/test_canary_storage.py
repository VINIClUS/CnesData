"""Armazenamento persistente do canary legado, mantido até a sua remoção própria."""

import json
import os
import shutil
from pathlib import Path

import pytest

from cnes_infra.control_plane_store.dynamodb_inventory import CONTROL_PLANE_INVENTORY
from tests.production.infra._aws_mock_defaults import MOCK_AWS_PROVIDERS
from tests.production.infra._processing_native import _native_result
from tests.production.infra._step_functions_iam_contracts import (
    Node,
    event_for,
    managed_resources,
    native_events,
)

ACCOUNT, PREFIX = "123456789012", "cnesdata-prod"
TABLE = f"arn:aws:dynamodb:us-east-2:{ACCOUNT}:table/{PREFIX}-canary"
INDEX, BUCKET = f"{TABLE}/index/gsi6", f"arn:aws:s3:::{PREFIX}-canary"
CLUSTER = f"arn:aws:ecs:us-east-2:{ACCOUNT}:cluster/{PREFIX}-processor"
SUBJECT = "module.subject"
API_ROLE = f"arn:aws:iam::{ACCOUNT}:role/{PREFIX}-api"
PROBE_KEY = "cnesdata/host-gate/missing-probe"
STORAGE_TYPES = {
    "aws_dynamodb_table",
    "aws_s3_bucket",
    "aws_s3_bucket_public_access_block",
    "aws_s3_bucket_ownership_controls",
    "aws_s3_bucket_versioning",
    "aws_s3_bucket_server_side_encryption_configuration",
    "aws_s3_bucket_object_lock_configuration",
    "aws_s3_bucket_lifecycle_configuration",
    "aws_s3_bucket_policy",
}
PROCESSING_BASE: Node = {
    "image_digest": "sha256:" + "a" * 64,
    "name_prefix": PREFIX,
    "repository_uri": f"{ACCOUNT}.dkr.ecr.us-east-2.amazonaws.com/{PREFIX}",
    "task_role_arns": {
        m: f"arn:aws:iam::{ACCOUNT}:role/{PREFIX}-{m}" for m in ("unit", "recovery", "audit")
    },
    "execution_role_arn": f"arn:aws:iam::{ACCOUNT}:role/{PREFIX}-execution",
    "log_group_name": f"/ecs/{PREFIX}-processor",
    "control_plane_table": f"{PREFIX}-control-plane",
    "data_bucket": f"{PREFIX}-data",
    "audit_bucket": f"{PREFIX}-audit",
    "audit_retention_days": 365,
    "state_machine_arn": f"arn:aws:states:us-east-2:{ACCOUNT}:stateMachine:{PREFIX}",
    "public_subnet_ids": ["subnet-production"],
    "security_group_id": "sg-production",
    "canary_storage_enabled": True,
    "api_probe_role_arn": None,
}


def _override(target: str, values: Node) -> str:
    return f"override_resource {{\n  target = {target}\n  values = {json.dumps(values)}\n}}\n"


def _processing_overrides() -> str:
    return (
        _override(f"{SUBJECT}.aws_dynamodb_table.canary[0]", {"arn": TABLE})
        + _override(f"{SUBJECT}.aws_s3_bucket.canary[0]", {"arn": BUCKET})
        + _override(f"{SUBJECT}.aws_ecs_cluster.processor", {"arn": CLUSTER})
    )


def _run_block(label: str, variables: Node) -> str:
    literals = "\n".join(f"    {name} = {json.dumps(value)}" for name, value in variables.items())
    return f'\nrun "{label}" {{\n  command = plan\n  variables {{\n{literals}\n  }}\n}}\n'


def _execute(
    tofu_context: tuple[str, dict[str, str]],
    request: tuple[Path, Path, tuple[str, str], str],
    base: Node,
    runs: dict[str, Node],
) -> list[Node]:
    root, prod_root, (source, label), overrides = request
    (root / "tests").mkdir(parents=True)
    module_path = os.path.relpath((prod_root / source).resolve(), root)
    declarations = "".join(f'variable "{name}" {{\n  type = any\n}}\n' for name in base)
    assignments = "".join(f"  {name} = var.{name}\n" for name in base)
    (root / "main.tf").write_text(
        'terraform {\n  required_providers {\n    aws = {\n      source = "hashicorp/aws"\n'
        '      version = "6.54.0"\n    }\n  }\n}\nprovider "aws" {\n  region = "us-east-2"\n}\n'
        f'{declarations}module "subject" {{\n  source = "{module_path}"\n'
        f"{assignments}}}\n",
        encoding="utf-8",
    )
    shutil.copyfile(prod_root / ".terraform.lock.hcl", root / ".terraform.lock.hcl")
    for name, changes in runs.items():
        file = name if name.startswith("invalido_") else "valido"
        with (root / "tests" / f"{file}.tftest.hcl").open("a", encoding="utf-8") as handle:
            if handle.tell() == 0:
                handle.write(MOCK_AWS_PROVIDERS + overrides)
            handle.write(_run_block(name, base | changes))
    tofu = (tofu_context[0], tofu_context[1] | {"TF_DATA_DIR": str(root / ".tofu")})
    init = _native_result(tofu, root, ("init", "-backend=false", "-input=false"), f"{label}-init")
    assert init.returncode == 0, f"setup_error init_{label}={init.stderr!r}"
    result = _native_result(
        tofu, root, ("test", "-no-color", "-json", "-verbose", "-test-directory=tests"), label
    )
    events = native_events(result.stdout)
    assert events, f"setup_error events_missing_{label}={result.stderr!r}"
    return events


@pytest.fixture(scope="module")
def processing_events(
    tmp_path_factory: pytest.TempPathFactory,
    prod_root: Path,
    tofu_context: tuple[str, dict[str, str]],
) -> list[Node]:
    runs = {
        "ativo": {},
        "desligado": {"canary_storage_enabled": False},
        "com_sonda_api": {"api_probe_role_arn": API_ROLE},
    }
    request = (
        tmp_path_factory.mktemp("canary-processing"),
        prod_root,
        ("../../modules/processing", "canary-processing"),
        _processing_overrides(),
    )
    return _execute(tofu_context, request, PROCESSING_BASE, runs)


def _plan(events: list[Node], label: str) -> Node:
    assert event_for(events, "test_run", label)["test_run"]["status"] == "pass", f"run={label}"
    return event_for(events, "test_plan", label)["test_plan"]


def _output(plan: Node, name: str) -> object:
    return plan["planned_values"].get("outputs", {}).get(name, {}).get("value")


def _canary_resources(plan: Node) -> dict[str, str]:
    return {r["address"]: r["type"] for r in plan["resource_changes"] if "canary" in r["address"]}


def _by_type(plan: Node, kind: str) -> Node:
    found = managed_resources(plan, kind)
    assert len(found) == 1, f"type={kind} count={len(found)}"
    return found[0]["change"]["after"]


def test_tabela_de_canary_tem_o_schema_do_inventario(processing_events: list[Node]) -> None:
    plan = _plan(processing_events, "ativo")
    table = _by_type(plan, "aws_dynamodb_table")
    inventory = CONTROL_PLANE_INVENTORY
    assert table["name"] == f"{PREFIX}-canary"
    assert (table["hash_key"], table["range_key"]) == (inventory.partition_key, inventory.sort_key)
    assert {(a["name"], a["type"]) for a in table["attribute"]} == {
        (name, inventory.key_attribute_type) for name in inventory.key_attributes()
    }
    indexes = {
        i["name"]: (
            [(k["attribute_name"], k["key_type"]) for k in i["key_schema"]],
            i["projection_type"],
        )
        for i in table["global_secondary_index"]
    }
    assert indexes == {
        i.name: ([(i.partition_key, "HASH"), (i.sort_key, "RANGE")], i.projection)
        for i in inventory.indexes
    }
    assert [(t["attribute_name"], t["enabled"]) for t in table["ttl"]] == [
        (inventory.ttl_attribute, True)
    ]
    assert table["deletion_protection_enabled"] is True
    assert [
        (p["enabled"], p["recovery_period_in_days"]) for p in table["point_in_time_recovery"]
    ] == [(True, 35)]
    caps = [{"max_read_request_units": 100, "max_write_request_units": 25}]
    assert table["on_demand_throughput"] == caps
    assert all(i["on_demand_throughput"] == caps for i in table["global_secondary_index"])


def test_bucket_de_canary_tem_object_lock_compliance_tls_e_bloqueio_publico(
    processing_events: list[Node],
) -> None:
    plan = _plan(processing_events, "ativo")
    assert _by_type(plan, "aws_s3_bucket")["object_lock_enabled"] is True
    lock = _by_type(plan, "aws_s3_bucket_object_lock_configuration")
    assert lock["rule"][0]["default_retention"][0] == {
        "mode": "COMPLIANCE",
        "days": 1,
        "years": None,
    }
    block = _by_type(plan, "aws_s3_bucket_public_access_block")
    assert all(
        block[k] is True
        for k in (
            "block_public_acls",
            "block_public_policy",
            "ignore_public_acls",
            "restrict_public_buckets",
        )
    )
    assert (
        _by_type(plan, "aws_s3_bucket_versioning")["versioning_configuration"][0]["status"]
        == "Enabled"
    )
    assert (
        _by_type(plan, "aws_s3_bucket_ownership_controls")["rule"][0]["object_ownership"]
        == "BucketOwnerEnforced"
    )
    sse = _by_type(plan, "aws_s3_bucket_server_side_encryption_configuration")
    assert sse["rule"][0]["apply_server_side_encryption_by_default"][0]["sse_algorithm"] == "AES256"
    policy = json.loads(_by_type(plan, "aws_s3_bucket_policy")["policy"])
    assert policy["Statement"] == [
        {
            "Sid": "DenyInsecureTransport",
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3:*",
            "Resource": [BUCKET, f"{BUCKET}/*"],
            "Condition": {"Bool": {"aws:SecureTransport": "false"}},
        }
    ]
    rule = _by_type(plan, "aws_s3_bucket_lifecycle_configuration")["rule"][0]
    assert rule["abort_incomplete_multipart_upload"][0]["days_after_initiation"] == 1


def test_politica_do_bucket_canary_so_nega_transporte_inseguro_sem_papel_da_sonda(
    processing_events: list[Node],
) -> None:
    plan = _plan(processing_events, "ativo")
    policy = json.loads(_by_type(plan, "aws_s3_bucket_policy")["policy"])
    assert [s["Sid"] for s in policy["Statement"]] == ["DenyInsecureTransport"]


def test_politica_do_bucket_canary_concede_a_sonda_so_ao_papel_da_api(
    processing_events: list[Node],
) -> None:
    plan = _plan(processing_events, "com_sonda_api")
    statements = json.loads(_by_type(plan, "aws_s3_bucket_policy")["policy"])["Statement"]
    deny, *allows = statements
    assert deny["Sid"] == "DenyInsecureTransport"
    assert deny["Effect"] == "Deny"
    get_probe = {
        "Sid": "ApiProbeGetMissingKey",
        "Effect": "Allow",
        "Principal": {"AWS": API_ROLE},
        "Action": "s3:GetObject",
        "Resource": f"{BUCKET}/{PROBE_KEY}",
    }
    list_bucket = {
        "Sid": "ApiProbeListBucket",
        "Effect": "Allow",
        "Principal": {"AWS": API_ROLE},
        "Action": "s3:ListBucket",
        "Resource": BUCKET,
    }
    expected = [get_probe, list_bucket]
    assert allows == expected


def test_saidas_de_armazenamento_do_canary(processing_events: list[Node]) -> None:
    plan = _plan(processing_events, "ativo")
    assert _output(plan, "canary_table_arn") == TABLE
    assert _output(plan, "canary_gsi6_arn") == INDEX
    assert _output(plan, "canary_bucket_arn") == BUCKET
    assert _output(plan, "canary_bucket_name") == f"{PREFIX}-canary"
    assert _output(plan, "canary_retention_days") == 1


def test_canary_ativo_so_cria_armazenamento_sem_iam(processing_events: list[Node]) -> None:
    plan = _plan(processing_events, "ativo")
    assert set(_canary_resources(plan).values()) == STORAGE_TYPES
    assert len(_canary_resources(plan)) == len(STORAGE_TYPES)


def test_armazenamento_desligado_por_padrao_nao_cria_recurso(processing_events: list[Node]) -> None:
    plan = _plan(processing_events, "desligado")
    module = plan["configuration"]["root_module"]["module_calls"]["subject"]["module"]
    assert module["variables"]["canary_storage_enabled"]["default"] is False
    assert _canary_resources(plan) == {}
    for name in (
        "canary_table_arn",
        "canary_gsi6_arn",
        "canary_bucket_arn",
        "canary_retention_days",
    ):
        assert _output(plan, name) is None, f"output={name}"
