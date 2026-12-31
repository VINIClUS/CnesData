"""Início do dispatch: reivindica o envio, chama o executor e registra a execução."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from cnes_domain.control_plane import (
    BindRunDispatch,
    ClaimRunDispatchStart,
    Conflict,
    ControlPlaneErrorCode,
    DispatchOutcome,
    DispatchStartClaim,
    FinishRunDispatch,
    RefuseRunDispatchStart,
    request_sha256,
)
from cnes_domain.environment_gate import DeferralReason, DispatchDeferred, execution_period

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.control_plane import RunDispatch
    from cnes_domain.environment_gate import UnitAdmission
    from cnes_domain.execution import ProcessorExecutorPort, StartRunExecution
    from cnes_domain.ports import ControlPlanePort

_BIND_ATTEMPTS = 5


@dataclass(frozen=True)
class StartAdmission:
    admission: UnitAdmission
    now: datetime
    lease_seconds: int

    def bind(
        self, dispatch: RunDispatch, execution_ref: str, claim: DispatchStartClaim | None
    ) -> BindRunDispatch:
        return BindRunDispatch(
            tenant_id=dispatch.tenant_id,
            run_id=dispatch.run_id,
            dispatch_id=dispatch.dispatch_id,
            execution_ref=execution_ref,
            now=self.now,
            lease_seconds=self.lease_seconds,
            claim=claim,
        )

    def cancel(self, dispatch: RunDispatch, claim: DispatchStartClaim | None) -> FinishRunDispatch:
        return FinishRunDispatch(
            tenant_id=dispatch.tenant_id,
            run_id=dispatch.run_id,
            dispatch_id=dispatch.dispatch_id,
            outcome=DispatchOutcome.CANCELED,
            finished_at=self.now,
            claim=claim,
        )

    def refuse(
        self, dispatch: RunDispatch, claim: DispatchStartClaim | None
    ) -> RefuseRunDispatchStart | None:
        if claim is None:
            return None
        return RefuseRunDispatchStart(
            tenant_id=dispatch.tenant_id,
            run_id=dispatch.run_id,
            dispatch_id=dispatch.dispatch_id,
            claim=claim,
            refused_at=self.now,
            environment=self.admission.environment or "prod",
            attempt_period=execution_period(self.now),
        )


def claim_dispatch_start(
    control_plane: ControlPlanePort,
    dispatch: RunDispatch,
    request: StartRunExecution,
    attempt: StartAdmission,
) -> DispatchStartClaim | DispatchDeferred | None:
    """Reivindica o único envio permitido pela admissão nativa."""
    admission = attempt.admission
    if admission.token is None:
        return None
    claim = DispatchStartClaim(
        dispatch_id=dispatch.dispatch_id,
        generation=dispatch.generation,
        permit_token=admission.token,
        fence_version=admission.fence_version or 0,
        request_sha256=request_sha256(request),
        promotion_id=admission.promotion_id,
    )
    claimed = control_plane.claim_run_dispatch_start(
        ClaimRunDispatchStart(
            tenant_id=dispatch.tenant_id,
            run_id=dispatch.run_id,
            dispatch_id=dispatch.dispatch_id,
            claim=claim,
            now=attempt.now,
            lease_seconds=attempt.lease_seconds,
            environment=admission.environment or "prod",
        )
    )
    return claim if claimed is not None else DispatchDeferred(DeferralReason.PERMIT_HELD)


def execute_dispatch_start(
    executor: ProcessorExecutorPort,
    request: StartRunExecution,
    claim: DispatchStartClaim | None,
) -> str:
    """Envia o request original carregando o claim quando suportado pelo executor."""
    start_with_claim = getattr(executor, "start_with_claim", None)
    if claim is not None and callable(start_with_claim):
        return cast("str", start_with_claim(request, claim))
    return executor.start(request)


def bind_started_dispatch(control_plane: ControlPlanePort, command: BindRunDispatch) -> RunDispatch:
    """Vincula a execução iniciada, relendo o run quando outra escrita vence a corrida.

    Raises:
        Conflict: Bind recusado, ou corrida perdida em todas as tentativas.
    """
    for _ in range(_BIND_ATTEMPTS - 1):
        try:
            return control_plane.bind_run_dispatch(command)
        except Conflict as error:
            if error.code != ControlPlaneErrorCode.TRANSACTION_CONFLICT:
                raise
    return control_plane.bind_run_dispatch(command)
