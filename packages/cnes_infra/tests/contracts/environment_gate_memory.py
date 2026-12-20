"""`EnvironmentGatePort` em memória só sobre as transições puras do domínio."""

from __future__ import annotations

from typing import TYPE_CHECKING

from cnes_domain.control_plane.environment_gate import (
    AcquisitionStatus,
    EnvironmentGateState,
    PermitAcquisition,
    bind_permit,
    close_fence,
    decide_acquisition,
    issue_permit,
    open_fence,
    reanchor_permit,
    release_permit,
    renew_permit,
    reopen_fence,
)
from cnes_domain.control_plane.execution_quota import AttemptStatus, decide_attempt

if TYPE_CHECKING:
    from cnes_domain.control_plane.environment_gate import (
        AcquireUnitPermit,
        BindUnitPermit,
        ClosePromotionFence,
        PromotionFence,
        ReanchorUnitPermit,
        ReleaseUnitPermit,
        RenewUnitPermit,
        ReopenPromotionFence,
        UnitPermit,
    )
    from cnes_domain.control_plane.execution_quota import (
        AttemptOutcome,
        ConsumeExecutionAttempt,
    )


class MemoryEnvironmentGate:
    """Gate de um ambiente: cada mutação é a transição pura aplicada ao estado lido."""

    def __init__(self, environment: str) -> None:
        self.fence: PromotionFence = open_fence(environment)
        self.permit: UnitPermit | None = None
        self.tokens = 0
        self.counted: dict[str, set[str]] = {}

    def observe_environment_gate(self, environment: str) -> EnvironmentGateState:
        return EnvironmentGateState(environment, self.fence, self.permit)

    def acquire_unit_permit(self, command: AcquireUnitPermit) -> PermitAcquisition:
        status = decide_acquisition(self.observe_environment_gate(command.environment), command)
        if status is AcquisitionStatus.ACQUIRED:
            self.tokens += 1
            self.permit = issue_permit(command, self.tokens)
        return PermitAcquisition(status, self.permit)

    def bind_unit_permit(self, command: BindUnitPermit) -> bool:
        return self._replace(bind_permit(self.permit, command))

    def renew_unit_permit(self, command: RenewUnitPermit) -> bool:
        return self._replace(renew_permit(self.permit, command))

    def reanchor_unit_permit(self, command: ReanchorUnitPermit) -> bool:
        return self._replace(reanchor_permit(self.permit, command))

    def release_unit_permit(self, command: ReleaseUnitPermit) -> bool:
        if not release_permit(self.permit, command):
            return False
        self.permit = None
        return True

    def close_promotion_fence(self, command: ClosePromotionFence) -> bool:
        closed = close_fence(self.fence, command)
        self.fence = closed or self.fence
        return closed is not None

    def reopen_promotion_fence(self, command: ReopenPromotionFence) -> bool:
        reopened = reopen_fence(self.fence, command)
        self.fence = reopened or self.fence
        return reopened is not None

    def consume_execution_attempt(self, command: ConsumeExecutionAttempt) -> AttemptOutcome:
        counted = self.counted.setdefault(command.period, set())
        outcome = decide_attempt(len(counted), counted, command)
        if outcome.status is AttemptStatus.COUNTED:
            counted.add(command.dispatch_id)
        return outcome

    def seed(self, permit: UnitPermit) -> None:
        """Grava o permit que só o claim de start do dispatch alcança, fora da porta."""
        self.tokens = max(self.tokens, permit.token)
        self.permit = permit

    def _replace(self, permit: UnitPermit | None) -> bool:
        if permit is None:
            return False
        self.permit = permit
        return True
