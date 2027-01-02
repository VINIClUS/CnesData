"""Listagens por tenant na tabela base: paginação, isolamento e cabeças RAW em uma leitura."""

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from cnes_domain.control_plane.entities import DatasetVersion, RunDependency
from cnes_domain.control_plane.enums import RunState
from cnes_domain.kernel.types import TenantId
from cnes_infra.control_plane_store import DynamoDBControlPlane, RawHead
from packages.cnes_infra.tests.contracts.clock import (
    _NOW,
    _TENANT,
    MutableClock,
    _agent,
    _raw_record,
    _run,
)
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import (
    _TABLE_NAME,
    ClientSpy,
    _create_table,
)

_OTHER = TenantId("355030")
_ST = RunDependency(source_type="CNES", file_subtype="ST", required=True)
_PF = RunDependency(source_type="CNES", file_subtype="PF", required=False)


@pytest.fixture
def ctx() -> Iterator[tuple[DynamoDBControlPlane, ClientSpy]]:
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        _create_table(client)
        spy = ClientSpy(client)
        yield DynamoDBControlPlane(spy, _TABLE_NAME, MutableClock(_NOW).now), spy


def _version(run_id: str, dataset: str, tenant_id: TenantId = _TENANT) -> DatasetVersion:
    return DatasetVersion(
        tenant_id=tenant_id,
        dataset_name=dataset,
        version_id=run_id,
        run_id=run_id,
        run_manifest_key=f"reconciliation/{tenant_id}/2026-07/{run_id}/run-manifest.json",
        created_at=_NOW,
    )


def _put_version(store: DynamoDBControlPlane, version: DatasetVersion) -> None:
    store._put_direct(store._version_item(version))


def test_lista_runs_do_tenant_em_varias_paginas(ctx) -> None:
    store, spy = ctx
    runs = [_run(f"run-{index}", RunState.WAITING_INPUTS) for index in range(3)]
    for run in runs:
        store.put_run(run)
    store.put_run(_run("run-alheia", RunState.PLANNED).model_copy(update={"tenant_id": _OTHER}))
    spy.query_limit = 1
    spy.query_requests.clear()

    listed = store.list_runs(_TENANT)

    assert sorted(run.run_id for run in listed) == ["run-0", "run-1", "run-2"]
    assert len(spy.query_requests) > 1


def test_lista_versoes_de_um_dataset_ou_de_todos(ctx) -> None:
    store, _ = ctx
    for version in (_version("run-a", "cnes"), _version("run-b", "sia")):
        _put_version(store, version)
    _put_version(store, _version("run-c", "cnes", _OTHER))

    assert [item.run_id for item in store.list_dataset_versions(_TENANT, "cnes")] == ["run-a"]
    everything = store.list_dataset_versions(_TENANT)
    assert {item.run_id for item in everything} == {"run-a", "run-b"}


def test_lista_agentes_so_do_tenant(ctx) -> None:
    store, _ = ctx
    store.put_agent(_agent("agent-a"))
    store.put_agent(_agent("agent-b", tenant_id=_OTHER))

    assert store.list_agents(_TENANT) == (_agent("agent-a"),)


def test_le_as_cabecas_raw_em_uma_unica_chamada(ctx) -> None:
    store, spy = ctx
    created_at = _NOW + timedelta(seconds=5)
    record = _raw_record("snap-1", "agent-a", 1, created_at)
    store._transact(store._raw_actions(record))
    spy.calls.clear()

    heads = store.list_raw_heads(_TENANT, "2026-07", (_ST, _PF))

    assert heads == (
        RawHead("CNES", "ST", "agent-a", created_at, record.manifest_id, record.manifest_key),
    )
    assert spy.calls == ["transact_get_items"]


def test_sem_fontes_nao_consulta_a_tabela(ctx) -> None:
    store, spy = ctx

    assert store.list_raw_heads(_TENANT, "2026-07", ()) == ()
    assert spy.calls == []


def _canceled(code: str) -> ClientError:
    response: Any = {
        "Error": {"Code": "TransactionCanceledException", "Message": "x"},
        "CancellationReasons": [{"Code": code}],
    }
    return ClientError(response, "TransactGetItems")


def _fail_reads(spy: ClientSpy, errors: list[ClientError]) -> None:
    original = spy.client.transact_get_items

    def read(**kwargs: Any) -> Any:
        if errors:
            raise errors.pop(0)
        return original(**kwargs)

    spy.transact_get_items = read  # type: ignore[attr-defined]


def test_repete_a_leitura_quando_uma_escrita_concorre(ctx) -> None:
    store, spy = ctx
    errors = [_canceled("TransactionConflict")] * 2
    _fail_reads(spy, errors)

    assert store.list_raw_heads(_TENANT, "2026-07", (_ST,)) == ()
    assert errors == []


@pytest.mark.parametrize(
    "errors",
    [[_canceled("TransactionConflict")] * 3, [_canceled("ThrottlingError")]],
    ids=["conflito-persistente", "outro-motivo"],
)
def test_propaga_a_falha_da_leitura_das_cabecas(ctx, errors: list[ClientError]) -> None:
    store, spy = ctx
    _fail_reads(spy, list(errors))

    with pytest.raises(ClientError):
        store.list_raw_heads(_TENANT, "2026-07", (_ST,))
