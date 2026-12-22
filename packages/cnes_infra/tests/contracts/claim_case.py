"""Caso, faltas de transporte e asserções comuns do contrato de claims."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

from cnes_domain.control_plane.errors import Conflict
from cnes_domain.control_plane.queries import RawIdentity
from cnes_domain.ports.control_plane import ControlPlanePort
from packages.cnes_infra.tests.contracts.clock import _TENANT

if TYPE_CHECKING:
    from collections.abc import Callable

    from cnes_domain.control_plane.commands import ClaimRunDispatchStart
    from cnes_domain.control_plane.errors import ControlPlaneErrorCode
    from packages.cnes_infra.tests.contracts.clock import MutableClock

    type Runner = Callable[[Any, MutableClock, ClaimFaults], None]

IDENTITY: Final = RawIdentity(_TENANT, "CNES", "ST", "2026-07")
LEASE: Final = timedelta(seconds=30)
EXPIRED: Final = timedelta(seconds=31)


@runtime_checkable
class ClaimFaults(Protocol):
    """Arma faltas de transporte e o permit do gate que o start do dispatch exige."""

    def transaction_in_progress(self) -> None:
        """A próxima transação é recusada com TransactionInProgress, sem efeito."""
        ...

    def lose_response(self) -> None:
        """A próxima transação é aplicada e a resposta se perde por timeout."""
        ...

    def conflict_after_apply(self) -> None:
        """A próxima transação é aplicada e a resposta chega como conflito condicional."""
        ...

    def preempt(self, competitor: Callable[[], object]) -> None:
        """A escrita de um concorrente chega antes da próxima transação."""
        ...

    def hold_start_permit(self, command: ClaimRunDispatchStart) -> None:
        """O dispatch do comando passa a deter o permit do ambiente."""
        ...


class NoFaults:
    """Faltas de transporte não existem num adapter sem transporte."""

    def transaction_in_progress(self) -> None:
        """Não arma nada."""

    def lose_response(self) -> None:
        """Não arma nada."""

    def conflict_after_apply(self) -> None:
        """Não arma nada."""

    def preempt(self, competitor: Callable[[], object]) -> None:
        """Executa o concorrente de imediato: o fake não separa leitura de escrita."""
        competitor()

    def hold_start_permit(self, command: ClaimRunDispatchStart) -> None:
        """O fake não exige permit para o start."""


@dataclass(frozen=True, slots=True)
class ClaimCase:
    """Executa um cenário de claim contra um adapter da porta do plano de controle."""

    name: str
    _runner: Runner = field(repr=False, compare=False)

    def run(self, adapter: Any, clock: MutableClock, faults: ClaimFaults) -> None:
        """Executa o caso e identifica qualquer falha pelo nome."""
        assert isinstance(adapter, ControlPlanePort), f"case={self.name}"
        assert isinstance(faults, ClaimFaults), f"case={self.name}"
        try:
            self._runner(adapter, clock, faults)
        except Exception as error:
            raise AssertionError(f"case={self.name}") from error


def rejects(
    expected: type[Conflict], code: ControlPlaneErrorCode, action: Callable[[], Any]
) -> None:
    """Exige o tipo exato do erro e o seu código."""
    raised: Conflict | None = None
    try:
        action()
    except Conflict as error:
        raised = error
    assert raised is not None, f"error_not_raised={expected.__name__} code={code}"
    assert (type(raised), raised.code) == (expected, code), f"error={raised!r}"


def outbox(adapter: Any) -> tuple[Any, ...]:
    """Returns: Eventos pendentes do outbox."""
    return adapter.read_outbox_page(None, 100).events
