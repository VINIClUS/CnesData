"""Fence de promoção e semáforo de unidade do ambiente: entidades, comandos e transições puras."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Final, TypeGuard

from cnes_domain.control_plane import DispatchState

if TYPE_CHECKING:
    from cnes_domain.kernel import TenantId

_ENVIRONMENT = re.compile(r"^[a-z][a-z0-9-]{0,31}$")
_DISPATCH_ID = re.compile(r"^[0-9a-f]{16}$")
_UNSTARTED = frozenset({None, DispatchState.RESERVED.value})
_CANCEL_BEFORE_SEND = "CANCEL_BEFORE_SEND"
START_REFUSED_RESOLUTION: Final = "START_REFUSED"
REFUSED_START_STATE: Final = "REFUSED"


class FenceState(StrEnum):
    OPEN = "OPEN"
    CLOSED = "CLOSED"


class AcquisitionStatus(StrEnum):
    ACQUIRED = "ACQUIRED"
    REENTERED = "REENTERED"
    FENCE_CLOSED = "FENCE_CLOSED"
    HELD = "HELD"


def require_environment(value: object) -> str:
    """Valida o nome do ambiente, que entra em texto puro nas chaves do gate.

    Args: value: Nome do ambiente.
    Returns: O nome validado.
    Raises: ValueError: Nome fora de `^[a-z][a-z0-9-]{0,31}$`.
    """
    if not isinstance(value, str) or not _ENVIRONMENT.fullmatch(value):
        raise ValueError("reason=invalid_environment field=environment")
    return value


def _require_text(value: object, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"reason=blank_value field={name}")


def _optional_text(value: object, name: str) -> None:
    if value is not None:
        _require_text(value, name)


def _require_utc(value: object, name: str) -> None:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError(f"reason=datetime_not_utc field={name}")


def _optional_utc(value: object, name: str) -> None:
    if value is not None:
        _require_utc(value, name)


def _require_at_least(value: object, name: str, minimum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"reason=out_of_range field={name}")


def _require_environment_match(expected: str, actual: str) -> None:
    if expected != actual:
        raise ValueError("reason=environment_mismatch")


def _require_token_command(environment: str, token: int, now: datetime) -> None:
    require_environment(environment)
    _require_at_least(token, "token", 1)
    _require_utc(now, "now")


def _require_fence_command(environment: str, promotion_id: str, now: datetime) -> None:
    require_environment(environment)
    _require_text(promotion_id, "promotion_id")
    _require_utc(now, "now")


@dataclass(frozen=True, slots=True)
class PromotionFence:
    """Fence de promoção; item ausente equivale a aberto na versão 0."""

    environment: str
    state: FenceState
    promotion_id: str | None
    version: int
    changed_at: datetime | None
    closed_membership: tuple[dict[str, object], ...] = ()
    closed_membership_sha256: str | None = None
    close_receipt: dict[str, object] | None = None
    confirmed_at: datetime | None = None

    def __post_init__(self) -> None:
        require_environment(self.environment)
        _optional_text(self.promotion_id, "promotion_id")
        _require_at_least(self.version, "version", 0)
        _optional_utc(self.changed_at, "changed_at")
        if self.state is FenceState.CLOSED and self.promotion_id is None:
            raise ValueError("reason=closed_fence_requires_promotion")


@dataclass(frozen=True, slots=True)
class PermitHolder:
    """Dispatch dono do permit; o dispatch_id é o nome determinístico da execução."""

    tenant_id: TenantId
    run_id: str
    dispatch_id: str
    generation: int | None = field(default=None, compare=False)
    request_sha256: str | None = field(default=None, compare=False)

    def __post_init__(self) -> None:
        _require_text(self.tenant_id, "tenant_id")
        _require_text(self.run_id, "run_id")
        if not _DISPATCH_ID.fullmatch(self.dispatch_id):
            raise ValueError("reason=invalid_hex16 field=dispatch_id")


@dataclass(frozen=True, slots=True)
class UnitPermit:
    """Permit da única unidade do ambiente; o token, não o lease, é a autoridade."""

    environment: str
    token: int
    holder: PermitHolder
    execution_ref: str | None
    acquired_at: datetime
    lease_until: datetime
    canary_promotion_id: str | None
    generation: int | None = None
    request_sha256: str | None = None
    start_state: str | None = None
    fence_version: int | None = None
    observed_at: datetime | None = None
    send_disabled_at: datetime | None = None
    resolution: str | None = None
    proof_sha256: str | None = None
    attempt_period: str | None = None

    def __post_init__(self) -> None:
        require_environment(self.environment)
        _require_at_least(self.token, "token", 1)
        _optional_text(self.execution_ref, "execution_ref")
        _require_utc(self.acquired_at, "acquired_at")
        _require_utc(self.lease_until, "lease_until")
        _optional_text(self.canary_promotion_id, "canary_promotion_id")
        if self.generation is not None:
            _require_at_least(self.generation, "generation", 1)
        if self.fence_version is not None:
            _require_at_least(self.fence_version, "fence_version", 0)
        _optional_text(self.start_state, "start_state")
        _optional_text(self.resolution, "resolution")
        _optional_text(self.proof_sha256, "proof_sha256")
        _optional_text(self.attempt_period, "attempt_period")
        _optional_utc(self.observed_at, "observed_at")
        _optional_utc(self.send_disabled_at, "send_disabled_at")


@dataclass(frozen=True, slots=True)
class EnvironmentGateState:
    """Leitura fortemente consistente do fence e do semáforo do ambiente."""

    environment: str
    fence: PromotionFence
    permit: UnitPermit | None
    closed_membership: tuple[dict[str, object], ...] = ()
    closed_membership_sha256: str | None = None
    settlement: bytes | None = None

    def __post_init__(self) -> None:
        require_environment(self.environment)
        _require_environment_match(self.environment, self.fence.environment)
        if self.permit is not None:
            _require_environment_match(self.environment, self.permit.environment)


@dataclass(frozen=True, slots=True)
class PermitAcquisition:
    """Resultado do acquire; fora de ACQUIRED/REENTERED, o permit é o do detentor atual."""

    status: AcquisitionStatus
    permit: UnitPermit | None

    def __post_init__(self) -> None:
        if self.permit is None and self.status is not AcquisitionStatus.FENCE_CLOSED:
            raise ValueError("reason=acquisition_requires_permit")


@dataclass(frozen=True, slots=True)
class AcquireUnitPermit:
    environment: str
    holder: PermitHolder
    now: datetime
    lease_seconds: int
    canary_promotion_id: str | None = None

    def __post_init__(self) -> None:
        require_environment(self.environment)
        _require_utc(self.now, "now")
        _require_at_least(self.lease_seconds, "lease_seconds", 1)
        _optional_text(self.canary_promotion_id, "canary_promotion_id")

    @property
    def lease_until(self) -> datetime:
        return self.now + timedelta(seconds=self.lease_seconds)


@dataclass(frozen=True, slots=True)
class BindUnitPermit:
    environment: str
    token: int
    execution_ref: str
    now: datetime

    def __post_init__(self) -> None:
        _require_token_command(self.environment, self.token, self.now)
        _require_text(self.execution_ref, "execution_ref")


@dataclass(frozen=True, slots=True)
class RenewUnitPermit:
    environment: str
    token: int
    now: datetime
    lease_seconds: int

    def __post_init__(self) -> None:
        _require_token_command(self.environment, self.token, self.now)
        _require_at_least(self.lease_seconds, "lease_seconds", 1)

    @property
    def lease_until(self) -> datetime:
        return self.now + timedelta(seconds=self.lease_seconds)


@dataclass(frozen=True, slots=True)
class ReanchorUnitPermit:
    """Reinicia a carência da prova de ausência no permit do token ainda sem bind."""

    environment: str
    token: int
    now: datetime

    def __post_init__(self) -> None:
        _require_token_command(self.environment, self.token, self.now)


@dataclass(frozen=True, slots=True)
class AttemptRefund:
    """Tentativa recusada que volta ao contador do mês em que foi contada."""

    period: str
    dispatch_id: str


@dataclass(frozen=True, slots=True)
class ReleaseUnitPermit:
    """Libera o permit do token; com anchor, só o permit sem bind ainda ancorado nele.

    Com refund, a liberação e a devolução da tentativa são uma única escrita.
    """

    environment: str
    token: int
    now: datetime
    anchor: datetime | None = None
    generation: int | None = None
    resolution: str | None = None
    proof: bytes | None = None
    refund: AttemptRefund | None = None

    def __post_init__(self) -> None:
        _require_token_command(self.environment, self.token, self.now)
        _optional_utc(self.anchor, "anchor")
        if self.refund is not None and self.resolution != START_REFUSED_RESOLUTION:
            raise ValueError("reason=refund_requires_refusal")


@dataclass(frozen=True, slots=True)
class ClosePromotionFence:
    environment: str
    promotion_id: str
    now: datetime

    def __post_init__(self) -> None:
        _require_fence_command(self.environment, self.promotion_id, self.now)


@dataclass(frozen=True, slots=True)
class ReopenPromotionFence:
    environment: str
    promotion_id: str
    now: datetime

    def __post_init__(self) -> None:
        _require_fence_command(self.environment, self.promotion_id, self.now)


def open_fence(environment: str) -> PromotionFence:
    """Retorna o fence de um ambiente sem item: aberto, sem promoção, versão 0."""
    return PromotionFence(environment, FenceState.OPEN, None, 0, None)


def decide_acquisition(
    state: EnvironmentGateState,
    command: AcquireUnitPermit,
) -> AcquisitionStatus:
    """Decide o acquire; o lease vencido nunca autoriza takeover do permit.

    Args: state: Leitura forte do gate; command: Acquire do dispatch.
    Returns: REENTERED, FENCE_CLOSED, HELD ou ACQUIRED, nessa precedência.
    Raises: ValueError: Comando de outro ambiente.
    """
    _require_environment_match(state.environment, command.environment)
    permit = state.permit
    if permit is not None and permit.holder == command.holder:
        return AcquisitionStatus.REENTERED
    fence = state.fence
    if fence.state is FenceState.CLOSED and command.canary_promotion_id != fence.promotion_id:
        return AcquisitionStatus.FENCE_CLOSED
    if permit is not None:
        return AcquisitionStatus.HELD
    return AcquisitionStatus.ACQUIRED


def issue_permit(command: AcquireUnitPermit, token: int) -> UnitPermit:
    """Emite o permit do acquire admitido com o token gerado pelo armazenamento.

    Returns: Permit do holder; com geração e request, já RESERVED para o start nativo.
    """
    holder = command.holder
    permit = UnitPermit(
        environment=command.environment,
        token=token,
        holder=PermitHolder(holder.tenant_id, holder.run_id, holder.dispatch_id),
        execution_ref=None,
        acquired_at=command.now,
        lease_until=command.lease_until,
        canary_promotion_id=command.canary_promotion_id,
    )
    if holder.generation is None or holder.request_sha256 is None:
        return permit
    return replace(
        permit,
        generation=holder.generation,
        request_sha256=holder.request_sha256,
        start_state=DispatchState.RESERVED.value,
    )


def _holds(permit: UnitPermit | None, environment: str, token: int) -> TypeGuard[UnitPermit]:
    if permit is None:
        return False
    _require_environment_match(permit.environment, environment)
    return permit.token == token


def bind_permit(permit: UnitPermit | None, command: BindUnitPermit) -> UnitPermit | None:
    """Vincula a execução ao permit do token e o marca STARTED; replay é idempotente.

    Returns: Permit vinculado, ou None com token divergente ou outra execução já vinculada.
    Raises: ValueError: Permit de outro ambiente.
    """
    if not _holds(permit, command.environment, command.token):
        return None
    if permit.execution_ref not in {None, command.execution_ref}:
        return None
    started = DispatchState.STARTED.value
    return replace(permit, execution_ref=command.execution_ref, start_state=started)


def renew_permit(permit: UnitPermit | None, command: RenewUnitPermit) -> UnitPermit | None:
    """Renova o lease do permit do token.

    Returns: Permit renovado, ou None com token divergente.
    Raises: ValueError: Permit de outro ambiente.
    """
    if not _holds(permit, command.environment, command.token):
        return None
    return replace(permit, lease_until=command.lease_until)


def reanchor_permit(permit: UnitPermit | None, command: ReanchorUnitPermit) -> UnitPermit | None:
    """Reancora no instante do comando a carência do permit do token ainda sem bind.

    Returns: Permit reancorado, ou None com token divergente, execução já vinculada, start
        além de RESERVED ou instante anterior ao anchor atual.
    Raises: ValueError: Permit de outro ambiente.
    """
    if not _holds(permit, command.environment, command.token):
        return None
    if permit.execution_ref is not None or permit.start_state not in _UNSTARTED:
        return None
    # The anchor only advances: a stale clock must never shorten the absence grace.
    if command.now < permit.acquired_at:
        return None
    return replace(permit, acquired_at=command.now)


def refused_attempt(permit: UnitPermit) -> AttemptRefund | None:
    """Returns: Tentativa a devolver do permit marcado REFUSED; None sem prova ou sem o mês."""
    refused = permit.start_state == REFUSED_START_STATE and permit.execution_ref is None
    if not refused or permit.attempt_period is None:
        return None
    return AttemptRefund(permit.attempt_period, permit.holder.dispatch_id)


def release_permit(permit: UnitPermit | None, command: ReleaseUnitPermit) -> bool:
    """Indica se o token detém o permit e o comando cumpre as guardas da liberação.

    Returns: True se anchor (sem bind), prova (sem ela, permit legado ou RESERVED),
        cancelamento (RESERVED sem bind), geração e refund (REFUSED) conferem com o permit.
    Raises: ValueError: Permit de outro ambiente.
    """
    if not _holds(permit, command.environment, command.token):
        return False
    unbound = permit.execution_ref is None
    unstarted = permit.start_state == DispatchState.RESERVED
    return (
        (command.anchor is None or (unbound and permit.acquired_at == command.anchor))
        and (command.proof is not None or permit.generation is None or unstarted)
        and (command.resolution != _CANCEL_BEFORE_SEND or (unbound and unstarted))
        and (command.generation is None or permit.generation == command.generation)
        and (command.refund is None or command.refund == refused_attempt(permit))
    )


def close_fence(fence: PromotionFence, command: ClosePromotionFence) -> PromotionFence | None:
    """Fecha o fence para a promoção; replay da mesma promoção é idempotente.

    Returns: Fence resultante, ou None se outra promoção o mantém fechado ou se a
        promoção já o reabriu.
    Raises: ValueError: Comando de outro ambiente.
    """
    _require_environment_match(fence.environment, command.environment)
    if fence.promotion_id == command.promotion_id:
        return fence if fence.state is FenceState.CLOSED else None
    if fence.state is FenceState.CLOSED:
        return None
    return PromotionFence(
        fence.environment,
        FenceState.CLOSED,
        command.promotion_id,
        fence.version + 1,
        command.now,
    )


def reopen_fence(fence: PromotionFence, command: ReopenPromotionFence) -> PromotionFence | None:
    """Reabre o fence só pela promoção que o fechou; o replay é idempotente.

    Returns: Fence aberto, ou None se a promoção não corresponde.
    Raises: ValueError: Comando de outro ambiente.
    """
    _require_environment_match(fence.environment, command.environment)
    if fence.promotion_id != command.promotion_id:
        return None
    if fence.state is FenceState.OPEN:
        return fence
    return PromotionFence(
        fence.environment,
        FenceState.OPEN,
        command.promotion_id,
        fence.version + 1,
        command.now,
    )
