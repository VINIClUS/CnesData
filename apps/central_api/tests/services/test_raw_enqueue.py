from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

import pytest
from pydantic import ValidationError

from central_api.services.raw_enqueue import RawEnqueueRequest, RawEnqueueService
from cnes_domain.control_plane.enums import JobState
from cnes_domain.control_plane.errors import Conflict
from cnes_domain.kernel.types import TenantId
from packages.cnes_infra.tests.aws_backend import open_dynamodb_plane

if TYPE_CHECKING:
    from collections.abc import Iterator

    from cnes_domain.control_plane.entities import Job
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

NOW = datetime(2026, 9, 26, tzinfo=UTC)


@pytest.fixture
def control() -> Iterator[DynamoDBControlPlane]:
    with open_dynamodb_plane(lambda: NOW) as plane:
        yield plane


def _service(control: DynamoDBControlPlane) -> RawEnqueueService:
    return RawEnqueueService(control, lambda: NOW)


def test_cria_dez_pares_raw_e_replay_idempotente(control) -> None:
    service = _service(control)
    request = RawEnqueueRequest(
        tenant_id=TenantId("354130"),
        agent_id="agent-1",
        competencia="2026-09",
    )

    first = service.enqueue(request, "same-key")
    second = service.enqueue(request, "same-key")

    assert second == first
    assert len(first) == 10
    assert {
        (
            cast("Job", control.get_job("354130", job_id)).source_type,
            cast("Job", control.get_job("354130", job_id)).file_subtype,
        )
        for job_id in first
    } == {
        ("CNES_LOCAL", "CNES_VINCULO"),
        ("SIHD", "SIHD_INTERNACAO"),
        ("SIHD", "SIHD_PROC_AIH"),
        ("BPA_MAG", "BPA_C"),
        ("BPA_MAG", "BPA_I"),
        ("SIA_LOCAL", "SIA_APA"),
        ("SIA_LOCAL", "SIA_BPI"),
        ("SIA_LOCAL", "SIA_BPIHST"),
        ("SIA_LOCAL", "DIM_SIGTAP"),
        ("SIA_LOCAL", "DIM_MUNICIPIO"),
    }
    assert all(
        cast("Job", control.get_job("354130", job_id)).state is JobState.PENDING for job_id in first
    )


def test_replay_completa_criacao_interrompida(control) -> None:
    service = _service(control)
    request = RawEnqueueRequest(
        tenant_id=TenantId("354130"), agent_id="agent-1", competencia="2026-09"
    )
    original = control.create_job
    calls = 0

    def fail_after_first(job, event):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("interrupted")
        return original(job, event)

    control.create_job = fail_after_first
    with pytest.raises(RuntimeError, match="interrupted"):
        service.enqueue(request, "same-key")
    control.create_job = original

    assert len(service.enqueue(request, "same-key")) == 10


def test_mesma_chave_com_pedido_diferente_rejeitada(control) -> None:
    service = _service(control)
    request = RawEnqueueRequest(
        tenant_id=TenantId("354130"), agent_id="agent-1", competencia="2026-09"
    )
    service.enqueue(request, "same-key")

    with pytest.raises(Conflict):
        service.enqueue(request.model_copy(update={"competencia": "2026-08"}), "same-key")


@pytest.mark.parametrize("tenant_id", ["354130/outro", "TENANT#x", ".."])
def test_pedido_rejeita_tenant_que_nao_e_componente_de_chave(tenant_id: TenantId) -> None:
    with pytest.raises(ValidationError, match="invalid_key_component"):
        RawEnqueueRequest.model_validate(
            {"tenant_id": tenant_id, "agent_id": "agent-1", "competencia": "2026-09"}
        )


def test_pedido_rejeita_competencia_com_digito_nao_ascii() -> None:
    with pytest.raises(ValidationError, match="competencia"):
        RawEnqueueRequest(
            tenant_id=TenantId("354130"),
            agent_id="agent-1",
            competencia="\u0662\u0660\u0662\u0666-09",
        )


def _enqueue_at(control: DynamoDBControlPlane, now: datetime, competencia: str) -> list[str]:
    request = RawEnqueueRequest(
        tenant_id=TenantId("354130"), agent_id="agent-1", competencia=competencia
    )
    return RawEnqueueService(control, lambda: now).enqueue(request, "clock-key")


@pytest.mark.parametrize(
    ("now", "competencia"),
    [
        (datetime(2026, 9, 26, tzinfo=UTC), "2026-09"),
        (datetime(2026, 10, 1, 3, 0, tzinfo=UTC), "2026-10"),
        (datetime(2027, 1, 1, 3, 0, tzinfo=UTC), "2027-01"),
        (datetime(2027, 1, 1, 2, 59, tzinfo=UTC), "2026-12"),
    ],
)
def test_aceita_competencia_ate_o_mes_corrente_de_sao_paulo(control, now, competencia) -> None:
    assert len(_enqueue_at(control, now, competencia)) == 10


@pytest.mark.parametrize(
    ("now", "competencia"),
    [
        (datetime(2026, 9, 26, tzinfo=UTC), "2026-10"),
        (datetime(2026, 10, 1, 2, 59, tzinfo=UTC), "2026-10"),
        (datetime(2027, 1, 1, 2, 59, tzinfo=UTC), "2027-01"),
        (datetime(2026, 12, 31, 12, tzinfo=UTC), "2027-01"),
    ],
)
def test_recusa_competencia_posterior_ao_mes_de_sao_paulo_sem_criar_job(
    control, now, competencia
) -> None:
    created = []
    control.create_job = lambda job, event: created.append(job)

    with pytest.raises(ValueError, match="competencia_future"):
        _enqueue_at(control, now, competencia)

    assert created == []


def test_recusa_nao_consome_a_chave_de_idempotencia(control) -> None:
    now = datetime(2026, 9, 26, tzinfo=UTC)
    with pytest.raises(ValueError, match="competencia_future"):
        _enqueue_at(control, now, "2026-10")

    assert len(_enqueue_at(control, now, "2026-09")) == 10
