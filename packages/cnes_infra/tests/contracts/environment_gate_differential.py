"""Diferencial aleatório do gate: a mesma sequência no puro, no adapter DynamoDB e no frame."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import timedelta
from random import Random
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.environment_gate.gate import (
    AcquireUnitPermit,
    BindUnitPermit,
    ClosePromotionFence,
    PermitHolder,
    ReanchorUnitPermit,
    ReleaseUnitPermit,
    RenewUnitPermit,
    ReopenPromotionFence,
    UnitPermit,
)
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.control_plane_store.dynamodb_environment_gate import fence_key, semaphore_key
from packages.cnes_infra.tests.contracts.environment_gate_contract import (
    CANARY,
    ENV,
    HOLDER,
    NATIVE,
    NOW,
    OTHER,
    OTHER_PROMOTION,
    PROMOTION,
)
from packages.cnes_infra.tests.contracts.environment_gate_memory import MemoryEnvironmentGate
from packages.cnes_infra.tests.contracts.environment_gate_moto import (
    FrameEnvironmentGate,
    semaphore_item,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from datetime import datetime

    type Step = tuple[str, Any]

SEED_STEP: Final = "seed"
_HOLDERS: Final = (HOLDER, OTHER, NATIVE, CANARY)
_CANARIES: Final = (None, PROMOTION, OTHER_PROMOTION)
_REFS: Final = ("exec-1", "exec-2")
_RESOLUTIONS: Final = (None, "TERMINAL", "CANCEL_BEFORE_SEND", "ABSENT_PROVEN")
_STARTS: Final = ("RESERVED", "STARTING", "STARTED")


def _instant(rng: Random) -> datetime:
    # A coarse grid makes anchors and acquire instants collide, as the anchored release needs.
    micro = rng.choice((0, 500_000))
    return NOW + timedelta(minutes=rng.randint(0, 3), microseconds=micro)


def _seeded(rng: Random) -> UnitPermit:
    holder = rng.choice(_HOLDERS[2:])
    identity = PermitHolder(holder.tenant_id, holder.run_id, holder.dispatch_id)
    acquired = _instant(rng)
    start = rng.choice(_STARTS)
    permit = UnitPermit(ENV, 1, identity, None, acquired, acquired + timedelta(minutes=5), None)
    return replace(
        permit,
        execution_ref="exec-1" if start == "STARTED" else None,
        canary_promotion_id=rng.choice(_CANARIES),
        generation=holder.generation,
        request_sha256=holder.request_sha256,
        start_state=start,
        fence_version=rng.choice((None, 1)),
    )


def _release(rng: Random, token: int) -> ReleaseUnitPermit:
    anchor = rng.choice((None, None, _instant(rng)))
    proof = rng.choice((None, b'{"resolution":"TERMINAL"}\n'))
    resolution = rng.choice(_RESOLUTIONS)
    return ReleaseUnitPermit(
        ENV, token, _instant(rng), anchor, rng.choice((None, 1, 2)), resolution, proof
    )


def _step(rng: Random) -> Step:
    token = rng.randint(1, 3)
    builders: dict[str, Callable[[], Any]] = {
        "acquire_unit_permit": lambda: AcquireUnitPermit(
            ENV, rng.choice(_HOLDERS), _instant(rng), rng.choice((60, 300)), rng.choice(_CANARIES)
        ),
        "bind_unit_permit": lambda: BindUnitPermit(ENV, token, rng.choice(_REFS), _instant(rng)),
        "renew_unit_permit": lambda: RenewUnitPermit(
            ENV, token, _instant(rng), rng.choice((60, 600))
        ),
        "reanchor_unit_permit": lambda: ReanchorUnitPermit(ENV, token, _instant(rng)),
        "release_unit_permit": lambda: _release(rng, token),
        "close_promotion_fence": lambda: ClosePromotionFence(
            ENV, rng.choice(_CANARIES[1:]), _instant(rng)
        ),
        "reopen_promotion_fence": lambda: ReopenPromotionFence(
            ENV, rng.choice(_CANARIES[1:]), _instant(rng)
        ),
        SEED_STEP: lambda: _seeded(rng),
    }
    weights = (3, 2, 1, 2, 3, 1, 1, 2)
    name = rng.choices(tuple(builders), weights)[0]
    return name, builders[name]()


def sequence(seed: int, index: int, length: int) -> tuple[Step, ...]:
    """Returns: Sequência determinística da semente e do índice; o seed fica com token 1."""
    rng = Random(seed * 1_000_003 + index)
    return tuple(_step(rng) for _ in range(length))


def _view(gate: Any) -> tuple[object, ...]:
    state = gate.observe_environment_gate(ENV)
    permit, fence = state.permit, state.fence
    holder = None if permit is None else permit.holder
    strict = None if holder is None else (holder.generation, holder.request_sha256)
    return permit, strict, (fence.state, fence.promotion_id, fence.version, fence.changed_at)


@dataclass(frozen=True, slots=True)
class _Moto:
    client: Any
    table: str


class DifferentialSubjects:
    """Os três gates sobre tabelas próprias; cada sequência começa sem fence e sem semáforo."""

    def __init__(
        self, plane: _Moto, frame: _Moto, memory: Callable[[], MemoryEnvironmentGate]
    ) -> None:
        self._plane, self._frame, self._memory = plane, frame, memory
        self.gates: tuple[Any, ...] = ()

    @classmethod
    def over(cls, plane: tuple[Any, str], frame: tuple[Any, str]) -> DifferentialSubjects:
        """Args: plane, frame: (cliente boto3, tabela) do adapter e do frame."""
        return cls(_Moto(*plane), _Moto(*frame), lambda: MemoryEnvironmentGate(ENV))

    def with_memory(self, memory: Callable[[], MemoryEnvironmentGate]) -> DifferentialSubjects:
        """Returns: Os mesmos clientes com outro gate em memória (ex.: um mutante)."""
        return DifferentialSubjects(self._plane, self._frame, memory)

    def reset(self) -> None:
        for moto in (self._plane, self._frame):
            for key in (fence_key(ENV), semaphore_key(ENV)):
                moto.client.delete_item(TableName=moto.table, Key=item_key(*key))
        plane = DynamoDBControlPlane(self._plane.client, self._plane.table, lambda: NOW)
        frame = FrameEnvironmentGate(self._frame.client, self._frame.table, NOW)
        self.gates = (self._memory(), plane, frame)

    def seed(self, template: UnitPermit) -> UnitPermit:
        memory = self.gates[0]
        permit = replace(template, token=memory.tokens + 1)
        memory.seed(permit)
        for moto in (self._plane, self._frame):
            moto.client.put_item(TableName=moto.table, Item=semaphore_item(permit))
        return permit


def _call(gate: Any, name: str, command: Any) -> object:
    try:
        return getattr(gate, name)(command)
    except Exception as error:  # A raise in one implementation is itself a divergence.
        return ("raised", type(error).__name__, str(error))


def _apply(subjects: DifferentialSubjects, step: Step) -> tuple[object, ...]:
    name, command = step
    if name == SEED_STEP:
        subjects.seed(command)
        return ()
    return tuple(_call(gate, name, command) for gate in subjects.gates)


def _differ(values: Sequence[object]) -> bool:
    return any(value != values[0] for value in values[1:])


def diverges(subjects: DifferentialSubjects, steps: Sequence[Step]) -> str | None:
    """Returns: Descrição da primeira divergência de retorno ou de estado observado, ou None."""
    subjects.reset()
    for index, step in enumerate(steps):
        results = _apply(subjects, step)
        views = tuple(_view(gate) for gate in subjects.gates)
        if (results and _differ(results)) or _differ(views):
            return f"step={index} results={results!r} views={views!r}"
    return None


def shrink(subjects: DifferentialSubjects, steps: Sequence[Step]) -> tuple[Step, ...]:
    """Returns: Subsequência que ainda diverge, sem passo removível um a um."""
    current = tuple(steps)
    index = 0
    while index < len(current):
        candidate = current[:index] + current[index + 1 :]
        if diverges(subjects, candidate) is not None:
            current = candidate
        else:
            index += 1
    return current


def explore(subjects: DifferentialSubjects, seed: int, count: int, length: int) -> str | None:
    """Returns: Relatório da primeira sequência divergente já reduzida, ou None."""
    for index in range(count):
        steps = sequence(seed, index, length)
        if diverges(subjects, steps) is None:
            continue
        minimal = shrink(subjects, steps)
        lines = "\n".join(f"  {name} {command!r}" for name, command in minimal)
        detail = diverges(subjects, minimal)
        return f"gate_differential_seed={seed} index={index} {detail}\n{lines}"
    return None
