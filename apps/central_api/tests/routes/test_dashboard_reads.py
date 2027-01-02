"""E2E em moto: do parquet publicado até o HTTP das competências, execuções e fontes."""

from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from typing import Any
from unittest.mock import Mock

import pytest
from botocore.exceptions import EndpointConnectionError
from fastapi import FastAPI
from fastapi.testclient import TestClient

from apps.central_api.tests.dashboard_support import NATIONAL, NOW, Published, Received, Stack
from apps.central_api.tests.iam_route_trace import (
    SUBJECT,
    TENANT,
    TOKEN,
    Recorder,
    recorded_api,
)
from apps.central_api.tests.services.test_serving_entitlement import (
    FakeProjection,
    _gates,
    _snapshot,
)
from central_api.routes import dashboard_reads
from central_api.services.billing_gates import ApiBillingGates
from central_api.services.dashboard_reads import DashboardReads
from central_api.services.serving_entitlement import ServingEntitlement
from cnes_contracts.manifests.raw import RawManifest, SourceType
from cnes_domain.billing.core.models import EntitlementAction, SubscriptionStatus
from cnes_domain.billing.core.shadow import ShadowObservation
from cnes_domain.control_plane.entities import Agent, RunUnit
from cnes_domain.control_plane.enums import AgentState, RunStage, RunState, RunUnitState
from cnes_domain.kernel.types import TenantId
from cnes_infra.control_plane_store._claim_actions import unit_item

BASE = "/api/v1/dashboard"
OTHER = TenantId("355030")
ROUTES = ("/competences", "/runs", "/sources?competencia=2026-09")
MEMBERSHIP = {"GetItem": 1}


class Api:
    def __init__(self, client: TestClient, recorder: Recorder, stack: Stack) -> None:
        self.client, self.recorder, self.stack = client, recorder, stack

    def get(self, path: str, tenant: str = TENANT) -> Any:
        headers = {"Authorization": f"Bearer {TOKEN}", "X-Tenant-Id": tenant}
        return self.client.get(f"{BASE}{path}", headers=headers)

    def json(self, path: str) -> Any:
        response = self.get(path)
        assert response.status_code == 200, response.text
        assert response.headers["cache-control"] == "private, no-store"
        return response.json()

    def calls(self, path: str) -> dict[str, int]:
        self.recorder.calls.clear()
        self.json(path)
        return dict(Counter(call.operation for call in self.recorder.calls))

    def read_only(self, retention_days: int) -> None:
        snapshot = _snapshot(SubscriptionStatus.CANCELED, retention_days=retention_days)
        self._entitle(snapshot)

    def shadow(self) -> list[ShadowObservation]:
        seen: list[ShadowObservation] = []
        observer = Mock(observe=seen.append)
        self._install(replace(_gates(FakeProjection(_snapshot())), observer=observer))
        return seen

    def revoke(self) -> None:
        self._entitle(_snapshot(SubscriptionStatus.ADMIN_REVOKED))

    def _entitle(self, snapshot: Any) -> None:
        self._install(_gates(FakeProjection(snapshot)))

    def _install(self, gates: ApiBillingGates) -> None:
        entitlement = ServingEntitlement(gates, lambda: NOW)
        reads = DashboardReads(self.stack.control, self.stack.store, entitlement)
        app: Any = self.client.app
        app.dependency_overrides[dashboard_reads.get_dashboard_reads] = lambda: reads


@pytest.fixture
def api(session_root_ca) -> Iterator[Api]:
    stack = Stack()
    with recorded_api(session_root_ca, stack.create) as (client, recorder):
        yield Api(client, recorder, stack)


def _unit(run_id: str, unit_id: str, error_code: str | None) -> RunUnit:
    state = RunUnitState.FAILED_FINAL if error_code else RunUnitState.PENDING
    return RunUnit(
        tenant_id=TENANT,
        run_id=run_id,
        unit_id=unit_id,
        stage=RunStage.RECONCILE,
        source_type=None,
        file_subtype=None,
        partition="all",
        depends_on_unit_ids=("unit-normalize",),
        input_manifests=(),
        state=state,
        attempt=1,
        fencing_token=1,
        lease_owner=None,
        lease_until=None,
        dispatch_id=None,
        output_manifests=(),
        error_code=error_code,
    )


def _fail(stack: Stack, item: Published) -> None:
    stack.run(item, RunState.FAILED)
    for unit in (_unit(item.run_id, "u1", "SCHEMA_INVALID"), _unit(item.run_id, "u2", None)):
        stack.control._put_direct(unit_item(unit))


def _agent(agent_id: str, tenant_id: TenantId = TENANT, version: str = "unknown") -> Agent:
    return Agent(
        tenant_id=tenant_id,
        agent_id=agent_id,
        state=AgentState.ACTIVE,
        version=version,
        certificate_fingerprint="f" * 64,
        last_seen_at=NOW,
        created_at=NOW,
    )


def test_competencias_trazem_so_a_publicacao_vigente_de_cada_uma(api: Api) -> None:
    api.stack.publish(Published("run-superada", created_at=NOW - timedelta(days=2)))
    api.stack.publish(Published("run-vigente"))
    api.stack.publish(Published("run-agosto", "2026-08", missing=(NATIONAL,)))
    api.stack.run(
        Published("run-aberta", "2026-10", created_at=NOW + timedelta(days=1)), RunState.PROCESSING
    )

    assert api.json("/competences?dataset=cnes") == [
        {
            "competencia": "2026-09",
            "run_id": "run-vigente",
            "published_at": "2026-11-08T11:42:00Z",
            "degraded": False,
        },
        {
            "competencia": "2026-08",
            "run_id": "run-agosto",
            "published_at": "2026-11-08T11:42:00Z",
            "degraded": True,
        },
    ]
    assert api.json("/competences?dataset=sia") == []


def test_execucoes_trazem_volume_duracao_e_codigos_de_erro(api: Api) -> None:
    api.stack.publish(Published("run-ok", missing=(NATIONAL,)))
    _fail(api.stack, Published("run-falha", created_at=NOW))

    failed, published = api.json("/runs")

    assert failed == {
        "run_id": "run-falha",
        "dataset": "cnes",
        "competencia": "2026-09",
        "state": "FAILED",
        "missing_sources": [],
        "created_at": "2026-11-08T11:42:00Z",
        "published_at": None,
        "duration_seconds": None,
        "volumes": None,
        "error_codes": ["SCHEMA_INVALID"],
    }
    assert published["state"] == "PUBLISHED_DEGRADED"
    assert published["missing_sources"] == [NATIONAL]
    assert published["duration_seconds"] == 180
    assert published["volumes"] == [
        {"source_type": "CNES_LOCAL", "file_subtype": "CNES_VINCULO", "rows": 2}
    ]
    assert [item["run_id"] for item in api.json("/runs?limit=1")] == ["run-falha"]


def test_manifesto_ausente_deixa_so_o_volume_nulo(api: Api) -> None:
    api.stack.publish(Published("run-ok"))
    api.stack.store.delete(f"reconciliation/{TENANT}/2026-09/run-ok/run-manifest.json")

    [run] = api.json("/runs")

    assert (run["volumes"], run["duration_seconds"]) == (None, 180)


def test_fontes_mostram_recebidas_ausentes_e_agentes(api: Api) -> None:
    full = api.stack.receive(Received("snap-1"))
    api.stack.receive(
        Received("snap-sih", SourceType.SIHD, "SIHD_INTERNACAO", rows=96, created_at=NOW)
    )
    api.stack.receive(Received("snap-8", competencia="2026-08", rows=7))
    api.stack.control.put_agent(_agent("sede-01"))
    api.stack.control.put_agent(_agent("sede-02", version="1.4.0"))
    api.stack.control.put_agent(_agent("alheio", OTHER))

    body = api.json("/sources?competencia=2026-09")

    sources = {(item["source_type"], item["file_subtype"]): item for item in body["sources"]}
    assert len(sources) == 11
    assert sources["CNES_LOCAL", "CNES_VINCULO"] == {
        "dataset": "cnes",
        "source_type": "CNES_LOCAL",
        "file_subtype": "CNES_VINCULO",
        "required": True,
        "present": True,
        "received_at": "2026-11-08T11:42:00Z",
        "rows": full.row_count,
        "agent": "sede-01",
    }
    national = sources["CNES_NACIONAL", "CNES_VINCULO"]
    assert (national["required"], national["present"]) == (False, False)
    assert (national["received_at"], national["rows"], national["agent"]) == (None, None, None)
    assert sources["SIHD", "SIHD_INTERNACAO"]["rows"] == 96
    assert body["agents"] == [
        {
            "agent_id": agent_id,
            "state": "ACTIVE",
            "version": version,
            "last_seen_at": "2026-11-08T11:42:00Z",
        }
        for agent_id, version in (("sede-01", None), ("sede-02", "1.4.0"))
    ]


def test_ultimo_envio_delta_nao_informa_linhas(api: Api) -> None:
    full = api.stack.receive(Received("snap-1"))
    api.stack.receive(Received("snap-2", rows=3, base=full, created_at=NOW + timedelta(hours=1)))

    [local] = [
        item
        for item in api.json("/sources?competencia=2026-09")["sources"]
        if item["source_type"] == "CNES_LOCAL"
    ]

    assert (local["present"], local["rows"]) == (True, None)
    assert local["received_at"] == "2026-11-08T12:42:00Z"


@pytest.mark.parametrize("replacement", [b"{}", None], ids=["ilegivel", "ausente"])
def test_manifesto_raw_sem_leitura_mantem_a_fonte_presente(api: Api, replacement) -> None:
    api.stack.receive(Received("snap-1"))
    key = f"raw/{TENANT}/CNES_LOCAL/2026-09/snap-1/manifest.json"
    api.stack.store.delete(key)
    if replacement is not None:
        api.stack.store._client.put_object(Bucket=api.stack.bucket, Key=key, Body=replacement)

    local = api.json("/sources?competencia=2026-09")["sources"][0]

    assert (local["present"], local["rows"], local["agent"]) == (True, None, "sede-01")


@pytest.mark.parametrize("field", ["manifest_id", "tenant_id"])
def test_manifesto_raw_de_outra_identidade_nao_informa_linhas(api: Api, field: str) -> None:
    raw = api.stack.receive(Received("snap-1"))
    other = {"manifest_id": "snap-9"}
    if field == "tenant_id":
        other = {"tenant_id": OTHER, "object_key": raw.object_key.replace(TENANT, OTHER)}
    body = RawManifest.model_validate_json(raw.model_copy(update=other).model_dump_json())
    key = f"raw/{TENANT}/CNES_LOCAL/2026-09/snap-1/manifest.json"
    api.stack.store._client.put_object(
        Bucket=api.stack.bucket, Key=key, Body=body.model_dump_json().encode()
    )

    local = api.json("/sources?competencia=2026-09")["sources"][0]

    assert (local["present"], local["rows"]) == (True, None)


@pytest.mark.parametrize("path", ROUTES)
def test_outro_tenant_e_negado_sem_ler_dados(api: Api, path: str) -> None:
    api.stack.publish(Published("run-a"))
    api.recorder.calls.clear()

    response = api.get(path, tenant=OTHER)

    assert (response.status_code, response.json()) == (403, {"detail": "tenant_not_allowed"})
    assert [call.operation for call in api.recorder.calls] == ["GetItem"]


@pytest.mark.parametrize("path", ROUTES)
def test_entitlement_revogado_nega_antes_de_ler(api: Api, path: str) -> None:
    api.stack.publish(Published("run-a"))
    api.revoke()
    api.recorder.calls.clear()

    response = api.get(path)

    assert (response.status_code, response.json()) == (
        403,
        {"detail": "serving_entitlement_denied"},
    )
    assert [call.operation for call in api.recorder.calls] == ["GetItem"]


def test_retencao_omite_publicacoes_e_execucoes_vencidas(api: Api) -> None:
    old = NOW - timedelta(days=31)
    api.stack.publish(Published("run-velha", "2026-08", old - timedelta(hours=1), old))
    api.stack.publish(Published("run-nova"))
    api.stack.run(Published("run-parada", created_at=old), RunState.FAILED)
    api.read_only(retention_days=30)

    assert [item["run_id"] for item in api.json("/competences")] == ["run-nova"]
    assert [item["run_id"] for item in api.json("/runs")] == ["run-nova"]


@pytest.mark.parametrize("path", ["/competences", "/runs"])
def test_retencao_conta_da_publicacao_e_nao_da_criacao(api: Api, path: str) -> None:
    api.stack.publish(Published("run-demorada", created_at=NOW - timedelta(days=31)))
    api.read_only(retention_days=30)

    assert [item["run_id"] for item in api.json(path)] == ["run-demorada"]


@pytest.mark.parametrize("path", ROUTES)
def test_shadow_observa_cada_leitura_do_dashboard(api: Api, path: str) -> None:
    api.stack.publish(Published("run-a"))
    api.stack.receive(Received("snap-1"))
    seen = api.shadow()

    api.json(path)

    assert [(item.action, item.tenant_id) for item in seen] == [
        (EntitlementAction.SERVING_ACCESS, TENANT)
    ]


def test_retencao_nega_fontes_em_vez_de_declarar_ausencia(api: Api) -> None:
    api.stack.receive(Received("snap-1", created_at=NOW - timedelta(days=31)))
    api.read_only(retention_days=30)

    response = api.get("/sources?competencia=2026-09")

    assert (response.status_code, response.json()) == (
        403,
        {"detail": "serving_entitlement_denied"},
    )
    assert api.get("/sources?competencia=2026-10").status_code == 200


def test_fonte_vencida_segue_presente_sem_detalhes_ao_lado_de_uma_recente(api: Api) -> None:
    api.stack.receive(Received("snap-1"))
    old = NOW - timedelta(days=90)
    api.stack.receive(Received("snap-2", SourceType.SIHD, "SIHD_INTERNACAO", created_at=old))
    api.read_only(retention_days=30)

    sources = api.json("/sources?competencia=2026-09")["sources"]

    details = {
        item["source_type"]: (item["present"], item["received_at"], item["rows"], item["agent"])
        for item in sources
        if item["present"]
    }
    assert details == {
        "CNES_LOCAL": (True, "2026-11-08T11:42:00Z", 1642, "sede-01"),
        "SIHD": (True, None, None, None),
    }


def test_competencias_usam_duas_consultas_e_nenhum_s3(api: Api) -> None:
    for index in range(4):
        api.stack.publish(Published(f"run-{index}", f"2026-0{index + 1}"))

    for _ in ("frio", "quente"):
        assert api.calls("/competences") == MEMBERSHIP | {"Query": 2}


def test_execucoes_leem_manifesto_e_erros_so_a_frio(api: Api) -> None:
    for index in range(4):
        api.stack.publish(Published(f"run-{index}", f"2026-0{index + 1}", missing=(NATIONAL,)))
    api.stack.publish(Published("run-completa"))
    for index in range(3):
        _fail(api.stack, Published(f"run-falha-{index}", created_at=NOW))

    cold, hot = api.calls("/runs"), api.calls("/runs")

    assert cold == MEMBERSHIP | {"Query": 2 + 4 + 3, "GetObject": 5}
    assert hot == MEMBERSHIP | {"Query": 2}


def test_erro_novo_de_run_em_processamento_nao_fica_preso_no_cache(api: Api) -> None:
    api.stack.run(Published("run-falha"), RunState.PROCESSING)
    api.stack.control._put_direct(unit_item(_unit("run-falha", "u1", None)))
    assert api.json("/runs")[0]["error_codes"] == []

    api.stack.control._put_direct(unit_item(_unit("run-falha", "u1", "TIMEOUT")))

    assert api.json("/runs")[0]["error_codes"] == ["TIMEOUT"]


def test_fontes_leem_as_cabecas_juntas_e_manifestos_so_a_frio(api: Api) -> None:
    api.stack.receive(Received("snap-1"))
    api.stack.receive(Received("snap-2", SourceType.SIHD, "SIHD_INTERNACAO"))
    fixed = MEMBERSHIP | {"TransactGetItems": 1, "Query": 1}

    cold = api.calls("/sources?competencia=2026-09")
    hot = api.calls("/sources?competencia=2026-09")

    assert cold == fixed | {"GetObject": 2}
    assert hot == fixed


@pytest.mark.parametrize(
    ("path", "status"),
    [
        ("/competences?dataset=demo", 404),
        ("/runs?limit=0", 422),
        ("/runs?limit=51", 422),
        ("/sources", 422),
        ("/sources?competencia=2026-13", 422),
        ("/sources?competencia=../raw", 422),
    ],
)
def test_entrada_invalida_e_recusada(api: Api, path: str, status: int) -> None:
    assert api.get(path).status_code == status


def test_run_publicado_sem_versao_vira_503(api: Api) -> None:
    api.stack.run(Published("run-a"), RunState.PUBLISHED)

    response = api.get("/competences")

    assert (response.status_code, response.json()) == (
        503,
        {"detail": "active_serving_unavailable"},
    )


def test_falha_de_transporte_vira_503_sem_endereco_no_log(api: Api, caplog) -> None:
    class Broken:
        def runs(self, *_: object) -> None:
            raise EndpointConnectionError(endpoint_url="https://bucket-secreto")

    app: Any = api.client.app
    app.dependency_overrides[dashboard_reads.get_dashboard_reads] = Broken

    response = api.get("/runs")

    assert (response.status_code, response.json()) == (
        503,
        {"detail": "dashboard_read_unavailable"},
    )
    assert "dashboard_read_failed error=EndpointConnectionError" in caplog.text
    assert "bucket-secreto" not in caplog.text


@pytest.mark.parametrize(("principal", "status"), [(False, 401), (True, 503)])
def test_sem_composicao_as_rotas_falham_fechadas(principal: bool, status: int) -> None:
    app = FastAPI()
    app.include_router(dashboard_reads.router)
    if principal:
        app.dependency_overrides[dashboard_reads.get_serving_principal] = lambda: (
            dashboard_reads.ServingPrincipal(TENANT, SUBJECT)
        )

    assert TestClient(app).get(f"{BASE}/runs").status_code == status
