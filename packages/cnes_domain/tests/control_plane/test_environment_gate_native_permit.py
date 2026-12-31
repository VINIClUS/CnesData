"""Transições puras do permit do dispatch nativo: geração, request e estado do start."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from cnes_domain.environment_gate.gate import (
    AcquireUnitPermit,
    AttemptRefund,
    BindUnitPermit,
    PermitHolder,
    ReanchorUnitPermit,
    ReleaseUnitPermit,
    UnitPermit,
    bind_permit,
    issue_permit,
    reanchor_permit,
    release_permit,
)
from cnes_domain.kernel.types import TenantId

NOW = datetime(2026, 10, 11, 12, tzinfo=UTC)
LATER = NOW + timedelta(minutes=20)
ENV = "prod"
REQUEST = "a" * 64
PROOF = b'{"resolution":"TERMINAL"}\n'
IDENTITY = PermitHolder(TenantId("354130"), "run-01", "0123456789abcdef")
NATIVE = PermitHolder(TenantId("354130"), "run-01", "0123456789abcdef", 1, REQUEST)
LEGACY = UnitPermit(ENV, 1, IDENTITY, None, NOW, NOW + timedelta(seconds=300), None)
RESERVED = replace(LEGACY, generation=1, request_sha256=REQUEST, start_state="RESERVED")


def _strict(holder: PermitHolder) -> tuple[object, ...]:
    return (
        holder.tenant_id,
        holder.run_id,
        holder.dispatch_id,
        holder.generation,
        holder.request_sha256,
    )


def test_acquire_com_geracao_e_request_emite_permit_reservado() -> None:
    permit = issue_permit(AcquireUnitPermit(ENV, NATIVE, NOW, 300), 1)

    assert permit == RESERVED
    assert _strict(permit.holder) == _strict(IDENTITY)


@pytest.mark.parametrize(
    "holder",
    [IDENTITY, replace(NATIVE, request_sha256=None), replace(NATIVE, generation=None)],
)
def test_acquire_sem_geracao_e_request_emite_permit_legado(holder: PermitHolder) -> None:
    permit = issue_permit(AcquireUnitPermit(ENV, holder, NOW, 300), 1)

    assert permit == LEGACY
    assert _strict(permit.holder) == _strict(IDENTITY)


@pytest.mark.parametrize("permit", [LEGACY, RESERVED, replace(RESERVED, start_state="STARTING")])
def test_bind_marca_o_permit_como_iniciado(permit: UnitPermit) -> None:
    bound = bind_permit(permit, BindUnitPermit(ENV, 1, "exec-1", NOW))

    assert bound == replace(permit, execution_ref="exec-1", start_state="STARTED")


@pytest.mark.parametrize(
    ("start_state", "applied"),
    [(None, True), ("RESERVED", True), ("STARTING", False), ("STARTED", False)],
)
def test_reanchor_so_no_permit_ainda_nao_iniciado(start_state: str | None, applied: bool) -> None:
    permit = replace(RESERVED, start_state=start_state)

    reanchored = reanchor_permit(permit, ReanchorUnitPermit(ENV, 1, LATER))

    assert reanchored == (replace(permit, acquired_at=LATER) if applied else None)


@pytest.mark.parametrize(
    ("permit", "proof", "released"),
    [
        (LEGACY, None, True),
        (replace(LEGACY, start_state="STARTED"), None, True),
        (RESERVED, None, True),
        (replace(RESERVED, start_state="STARTING"), None, False),
        (replace(RESERVED, start_state="STARTED"), None, False),
        (replace(RESERVED, start_state=None), None, False),
        (replace(RESERVED, start_state="STARTED"), PROOF, True),
    ],
)
def test_release_sem_prova_so_de_permit_legado_ou_reservado(
    permit: UnitPermit, proof: bytes | None, released: bool
) -> None:
    command = ReleaseUnitPermit(ENV, 1, LATER, proof=proof)

    assert release_permit(permit, command) is released


@pytest.mark.parametrize(
    ("permit", "released"),
    [
        (RESERVED, True),
        (replace(RESERVED, execution_ref="exec-1"), False),
        (replace(RESERVED, start_state="STARTING"), False),
        (replace(RESERVED, start_state="STARTED", execution_ref="exec-1"), False),
        (LEGACY, False),
    ],
)
def test_cancelamento_antes_do_envio_exige_permit_reservado_sem_bind(
    permit: UnitPermit, released: bool
) -> None:
    command = ReleaseUnitPermit(ENV, 1, LATER, None, None, "CANCEL_BEFORE_SEND", PROOF)

    assert release_permit(permit, command) is released


@pytest.mark.parametrize(
    ("permit", "generation", "released"),
    [(RESERVED, 1, True), (RESERVED, 2, False), (LEGACY, 1, False), (LEGACY, None, True)],
)
def test_release_com_geracao_exige_a_mesma_geracao(
    permit: UnitPermit, generation: int | None, released: bool
) -> None:
    command = ReleaseUnitPermit(ENV, 1, LATER, generation=generation)

    assert release_permit(permit, command) is released


_REFUND = AttemptRefund("2026-10", IDENTITY.dispatch_id)
_REFUSED = replace(RESERVED, start_state="REFUSED", attempt_period="2026-10")


@pytest.mark.parametrize(
    ("permit", "released"),
    [
        (_REFUSED, True),
        (replace(_REFUSED, start_state="STARTING"), False),
        (replace(_REFUSED, execution_ref="exec-1"), False),
        (replace(_REFUSED, attempt_period="2026-11"), False),
        (replace(_REFUSED, attempt_period=None), False),
        (replace(_REFUSED, holder=replace(IDENTITY, dispatch_id="f" * 16)), False),
    ],
    ids=["recusado", "enviado", "com_execucao", "outro_mes", "sem_mes", "outro_dispatch"],
)
def test_devolucao_exige_a_recusa_do_mesmo_dispatch_e_mes(
    permit: UnitPermit, released: bool
) -> None:
    command = ReleaseUnitPermit(ENV, 1, LATER, None, 1, "START_REFUSED", PROOF, refund=_REFUND)

    assert release_permit(permit, command) is released


@pytest.mark.parametrize("resolution", [None, "TERMINAL", "CANCEL_BEFORE_SEND", "ABSENT_PROVEN"])
def test_devolucao_so_acompanha_a_liberacao_por_recusa(resolution: str | None) -> None:
    with pytest.raises(ValueError, match="refund_requires_refusal"):
        ReleaseUnitPermit(ENV, 1, LATER, None, 1, resolution, PROOF, _REFUND)
