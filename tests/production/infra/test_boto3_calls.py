from pathlib import Path

import pytest

from tests.production.infra._boto3_calls import boto3_calls

FACTORIES = """import boto3
from boto3 import client as make_client
from boto3.session import Session

def build(holder):
    holder.storage = boto3.client("s3")
    holder.cdn = boto3.client("cloudfront")
"""
CALLS = """def run(clients, holder, bucket, extra):
    bucket_client = clients.s3
    bucket_client.delete_object(Bucket=bucket, Key="k")
    holder.storage.delete_objects(Bucket=bucket)
    session = Session().client("s3")
    session.get_object(**{"Bucket": bucket, "VersionId": "v"})
    boto3.resource("s3").Object(bucket, "k").get()
    make_client("ecs").describe_services()
    parameters = {"Bucket": bucket}
    parameters["VersionId"] = "v"
    clients.s3.head_object(**parameters)
    clients.s3.put_object(**extra)
    source = {"Bucket": bucket, "Key": "k", "VersionId": "v"}
    clients.s3.copy_object(Bucket=bucket, Key="k", CopySource=source)
    clients.s3.copy_object(Bucket=bucket, Key="k", CopySource=extra)
    clients.s3.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    clients.s3.get_waiter("object_exists").wait(Bucket=bucket)
    holder.cdn.create_invalidation(DistributionId="d")
    result = clients.s3.get_object(Bucket=bucket)
    result["Body"].read()
"""


@pytest.fixture
def calls(tmp_path: Path) -> dict[int, str]:
    (tmp_path / "factories.py").write_text(FACTORIES, encoding="utf-8")
    (tmp_path / "calls.py").write_text(FACTORIES + CALLS, encoding="utf-8")
    found = boto3_calls(tmp_path, [tmp_path / "factories.py", tmp_path / "calls.py"])
    offset = FACTORIES.count("\n")
    return {call.line - offset: call.key for call in found if call.path == "calls.py"}


def test_extrator_segue_alias_session_resource_e_import_direto(calls: dict[int, str]) -> None:
    assert {line: calls.get(line) for line in (3, 4, 6, 7, 8, 18)} == {
        3: "s3.delete_object",
        4: "s3.delete_objects",
        6: "s3.get_object@version",
        7: "s3.Object",
        8: "ecs.describe_services",
        18: "cloudfront.create_invalidation",
    }


def test_extrator_le_version_id_em_kwargs_e_copy_source(calls: dict[int, str]) -> None:
    assert {line: calls.get(line) for line in (11, 12, 14, 15)} == {
        11: "s3.head_object@version",
        12: "s3.put_object@unresolved",
        14: "s3.copy_object@version",
        15: "s3.copy_object@unresolved",
    }


def test_extrator_resolve_paginator_e_waiter_pela_operacao(calls: dict[int, str]) -> None:
    assert (calls.get(16), calls.get(17)) == ("s3.list_objects_v2", "s3.waiter:object_exists")


def test_extrator_ignora_o_que_nao_e_chamada_de_cliente(calls: dict[int, str]) -> None:
    assert sorted(calls) == [3, 4, 6, 7, 8, 11, 12, 14, 15, 16, 17, 18, 19]
