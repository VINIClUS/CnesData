"""Simulação por seed de N workers sobre claims e outbox no adapter DynamoDB sob moto."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import timedelta
from functools import partial
from random import Random
from typing import TYPE_CHECKING, Any, Final

import boto3
from botocore.exceptions import ReadTimeoutError
from moto import mock_aws

from cnes_domain.control_plane.commands import CancelJob, ReserveRunDispatch
from cnes_domain.control_plane.entities import OutboxEvent
from cnes_domain.control_plane.errors import Conflict
from cnes_domain.outbox.dispatcher import dispatch_once
from cnes_infra.control_plane.dynamodb_codec import decode_model
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.contracts import clock as fx
from packages.cnes_infra.tests.contracts.claim_job_cases import complete_command, fail_command
from packages.cnes_infra.tests.contracts.claim_transactions_moto import FaultyClient
from packages.cnes_infra.tests.contracts.claim_unit_cases import fail_unit_command
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME, _create_table

if TYPE_CHECKING:
    from collections.abc import Callable

WORKERS: Final = ("worker-a", "worker-b", "worker-c")
_OPS: Final = {
    "job.claim": 4,
    "job.renew": 1,
    "job.complete": 3,
    "job.fail": 2,
    "job.cancel": 0.3,
    "unit.claim": 4,
    "unit.commit": 3,
    "unit.fail": 2,
    "outbox.deliver": 3,
}
_TERMINAL: Final = frozenset({"SUCCEEDED", "FAILED_FINAL", "CANCEL_REQUESTED"})
_SETTLED: Final = _TERMINAL | {"FAILED_RETRYABLE"}


@dataclass(frozen=True, slots=True)
class Step:
    worker: int
    op: str
    age: int
    final: bool
    fault: str | None
    advance: int
    rival: Step | None = None


@dataclass(frozen=True, slots=True)
class Scenario:
    skews: tuple[int, ...]
    steps: tuple[Step, ...]


@dataclass(slots=True)
class Outcome:
    trace: list[str] = field(default_factory=list[str])
    seen: Counter[str] = field(default_factory=Counter[str])
    violation: str | None = None
    executed: int = 0


class Violation(BaseException):
    pass


def _require(holds: bool, invariant: str, detail: object) -> None:
    if not holds:
        raise Violation(f"{invariant}: {detail}")


def _step(rng: Random, rival: bool = False) -> Step:
    op = rng.choices(tuple(_OPS), tuple(_OPS.values()))[0]
    fault = rng.choices((None, "lost", "race"), (6, 2, 0 if rival else 3))[0]
    return Step(
        rng.randrange(len(WORKERS)),
        op,
        rng.choice((0, 0, 1, 2, 3)),
        rng.random() < 0.1,
        fault,
        rng.choice((0, 0, 0, 5, 31)),
        _step(rng, rival=True) if fault == "race" else None,
    )


def scenario(seed: int, index: int, length: int) -> Scenario:
    """Returns: Skews e passos determinísticos da semente e do índice."""
    rng = Random(seed * 1_000_003 + index)
    skews = tuple(rng.choice((-20, 0, 20)) for _ in WORKERS)
    return Scenario(skews, tuple(_step(rng) for _ in range(length)))


class _RacingClient(FaultyClient):
    before: Callable[[], None] | None = None
    lost: int = 0

    def transact_write_items(self, **request: Any) -> Any:
        hook, self.before = self.before, None
        if hook is not None:
            hook()
        try:
            return super().transact_write_items(**request)
        except ReadTimeoutError:
            self.lost += 1
            raise


class _Sink:
    def __init__(self, world: _World, step: Step | None) -> None:
        self.world, self.step = world, step

    def append(self, event: OutboxEvent) -> None:
        self.world.result.seen["redelivery"] += event.event_id in self.world.delivered
        first = self.world.delivered.setdefault(event.event_id, event)
        _require(first == event, "entrega_divergente", event.event_id)
        if self.step and self.step.rival:
            self.world.deliver(replace(self.step.rival, fault=None))
        if self.step and self.step.fault == "lost":
            raise TimeoutError("sink=crash_after_append")


class _World:
    def __init__(self, client: Any, skews: tuple[int, ...]) -> None:
        self.clock = fx.MutableClock(fx._NOW)
        self.raw = client
        self.skews = skews
        self.clients = tuple(_RacingClient(client) for _ in WORKERS)
        self.planes = tuple(
            DynamoDBControlPlane(faulty, _TABLE_NAME, partial(self.now, worker))
            for worker, faulty in enumerate(self.clients)
        )
        self.grants: dict[tuple[int, str], list[int]] = {}
        self.holders: dict[tuple[str, int], str] = {}
        self.settled: dict[str, set[int]] = {"job": set(), "unit": set()}
        self.rows: dict[str, Any] = {}
        self.delivered: dict[str, OutboxEvent] = {}
        self.result = Outcome()
        self.writes = 0
        self.dispatch_id = self._prepare()

    def now(self, worker: int) -> Any:
        return self.clock.instant + timedelta(seconds=self.skews[worker])

    def _prepare(self) -> str:
        plane = self.planes[0]
        plane.put_agent(fx._agent("agent-a"))
        plane.create_job(fx._job("job-a"), fx._event("job-created"))
        plane.put_run(fx._run("run-a"))
        fx._put_units(plane, (fx._unit("unit-a"),))
        reserve = ReserveRunDispatch(
            tenant_id=fx._TENANT,
            run_id="run-a",
            wave_id=fx._WAVE_A,
            unit_ids=("unit-a",),
            now=self.clock.now(),
            lease_seconds=10**6,
        )
        dispatch = plane.reserve_run_dispatch(reserve)
        self.rows = self._read()
        return dispatch.dispatch_id

    def _read(self) -> dict[str, Any]:
        job = self.planes[0].get_job(fx._TENANT, "job-a")
        unit = self.planes[0].list_run_units(fx._TENANT, "run-a")[0]
        return {"job": job, "unit": unit}

    def _events(self) -> list[OutboxEvent]:
        items = self.raw.scan(
            TableName=_TABLE_NAME,
            ConsistentRead=True,
            FilterExpression="entity = :kind",
            ExpressionAttributeValues={":kind": {"S": "OUTBOXEVENT"}},
        )["Items"]
        return [decode_model(item, OutboxEvent) for item in items]

    def check(self) -> None:
        writes = sum(len(client.writes) for client in self.clients)
        if writes == self.writes:
            return
        self.writes = writes
        rows, events = self._read(), self._events()
        for target, row in rows.items():
            old, token = self.rows[target], row.fencing_token
            _require(token >= old.fencing_token, "token_regrediu", (old, row))
            _require(old.state not in _TERMINAL or row == old, "terminal_mudou", (old, row))
            if row.lease_owner is not None:
                if token > old.fencing_token and old.lease_until is not None:
                    now = self.now(WORKERS.index(row.lease_owner))
                    _require(old.lease_until <= now, "lease_vivo_tomado", (old, row, now))
                holder = self.holders.setdefault((target, token), row.lease_owner)
                _require(holder == row.lease_owner, "dois_donos", (holder, row))
            if row.state in _SETTLED:
                self.settled[target].add(token)
            emitted = [str(e.payload["token"]) for e in events if e.aggregate_id == target]
            _require(
                sorted(emitted) == sorted(map(str, self.settled[target])),
                "evento_diverge_da_transicao",
                (target, emitted, row),
            )
            committed = [
                e
                for e in events
                if e.aggregate_id == target and e.event_type.endswith((".complete", ".commit"))
            ]
            _require(len(committed) <= 1, "resultado_duplicado", committed)
        self.rows = rows

    def _call(self, step: Step, token: int) -> Callable[[], Any]:
        plane, owner = self.planes[step.worker], WORKERS[step.worker]
        clock = fx.MutableClock(self.now(step.worker))
        target, op = step.op.split(".")
        if op == "claim":
            if target == "job":
                return partial(plane.claim_job, fx._claim_job("job-a", owner, clock))
            claim = fx._claim_unit_command(self.dispatch_id, owner, clock)
            return partial(plane.claim_run_unit, claim)
        if op == "renew":
            update = {"owner": owner, "fencing_token": token}
            return partial(plane.renew_job_lease, fx._renew_job(clock).model_copy(update=update))
        event = OutboxEvent(
            tenant_id=fx._TENANT,
            event_id=f"{step.op}-{token}",
            event_type=step.op,
            aggregate_id=target,
            payload={"token": token},
            created_at=fx._NOW,
            delivered_at=None,
        )
        finish = self._finish_job if target == "job" else self._finish_unit
        return partial(*finish(step, token), event)

    def _finish_job(self, step: Step, token: int) -> tuple[Any, Any]:
        plane, owner = self.planes[step.worker], WORKERS[step.worker]
        if step.op == "job.cancel":
            cancel = CancelJob(tenant_id=fx._TENANT, job_id="job-a", requested_by=owner)
            return plane.cancel_job, cancel
        if step.op == "job.fail":
            return plane.fail_job, fail_command(owner, token, not step.final)
        record = fx._raw_record(f"{owner}-{token}", "agent-a", 1, fx._NOW)
        return plane.complete_job, complete_command(owner, token, record)

    def _finish_unit(self, step: Step, token: int) -> tuple[Any, Any]:
        plane, owner = self.planes[step.worker], WORKERS[step.worker]
        lease = (self.dispatch_id, owner, token)
        if step.op == "unit.fail":
            return plane.fail_run_unit, fail_unit_command(lease, not step.final)
        update = {"output_manifests": (fx._ref(f"{owner}-{token}"),)}
        return plane.commit_run_unit, fx._commit_command(*lease).model_copy(update=update)

    def deliver(self, step: Step) -> None:
        self.clock.advance(timedelta(microseconds=1))
        sink = _Sink(self, step)
        dispatch_once(self.planes[step.worker], sink, self.now(step.worker), limit=2)

    def apply(self, step: Step) -> None:
        self.clock.advance(timedelta(seconds=step.advance))
        if step.op == "outbox.deliver":
            self.deliver(step)
            self.check()
            return
        target, op = step.op.split(".")
        holder = self.rows[target].lease_owner
        if step.age == 0 and holder and op != "claim":
            step = replace(step, worker=WORKERS.index(holder))
        known = self.grants.get((step.worker, target), [])
        before, now = self.rows[target], self.now(step.worker)
        if op == "claim":
            token = 0
        elif step.age == 3 or op == "cancel":
            token = before.fencing_token
        elif known:
            token = known[-1 - min(step.age // 2, len(known) - 1)]
        else:
            return
        result, disturbed = self._run_op(step, self._call(step, token))
        if op != "claim" and not isinstance(result, Conflict):
            row = self._read()[target]
            _require(row.fencing_token == token, "token_velho_aceito", (step, token, row))
            if op == "cancel":
                _require(row.state == "CANCEL_REQUESTED", "cancelamento_ignorado", (step, row))
            else:
                held = before.lease_owner == WORKERS[step.worker] and before.lease_until > now
                _require(held, "aceito_sem_lease_vivo", (step, before, now))
        self.check()
        self._record(step, token, before, (result, disturbed))
        if op == "cancel" and not isinstance(result, Conflict):
            holder = WORKERS.index(before.lease_owner)
            self.apply(Step(holder, "job.complete", 3, False, None, 0))

    def _run_op(self, step: Step, call: Callable[[], Any]) -> tuple[Any, bool]:
        client = self.clients[step.worker]
        lost, hook = client.lost, None
        if step.rival is not None:
            client.before = hook = partial(self.apply, step.rival)
        if step.fault == "lost":
            client.armed.append("lost")
        try:
            try:
                result = call()
            except ReadTimeoutError:
                result = call()
        except Conflict as error:
            result = error
        finally:
            raced = hook is not None and client.before is not hook
            client.armed.clear()
            client.before = None
        dropped = step.fault == "lost" and client.lost > lost
        self.result.seen[f"lost.{step.op}"] += dropped
        return result, raced or dropped

    def _record(self, step: Step, token: int, before: Any, outcome: tuple[Any, bool]) -> None:
        result, disturbed = outcome
        target, op = step.op.split(".")
        row, seen = self.rows[target], self.result.seen
        if result is None or isinstance(result, Conflict):
            seen[f"stale.{target}"] += 0 < token < before.fencing_token
            seen[f"cas_lost.{target}"] += step.rival is not None and row != before
            _require(disturbed or row == before, "recusa_com_efeito", (step, before, row))
        elif op == "claim":
            self.grants.setdefault((step.worker, target), []).append(result.fencing_token)
            seen[f"reclaim.{target}"] += before.lease_owner is not None
        else:
            seen[step.op] += 1
        label = getattr(result, "code", "none" if result is None else "ok")
        self.result.trace.append(
            f"w={step.worker} {step.op} token={token} {label} {row.state} {row.fencing_token}"
        )

    def drain(self) -> None:
        for _ in range(4 * len(self._events())):
            self.deliver(Step(0, "outbox.deliver", 0, False, None, 0))
        stored = self._events()
        pending = [e.event_id for e in stored if e.delivered_at is None]
        _require(not pending, "evento_nao_entregue", pending)
        _require(set(self.delivered) == {e.event_id for e in stored}, "entrega_perdida", stored)


def dynamodb_client() -> Any:
    """Returns: Cliente com credenciais falsas, reutilizável entre tabelas do moto."""
    return boto3.client(
        "dynamodb",
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",  # noqa: S106
    )


def run(client: Any, case: Scenario) -> Outcome:
    """Returns: Trace, contadores e primeira violação do cenário numa tabela vazia."""
    with mock_aws():
        _create_table(client)
        world = _World(client, case.skews)
        try:
            for step in case.steps:
                world.result.executed += 1
                world.apply(step)
            world.drain()
        except Violation as error:
            world.result.violation = str(error)
        except Exception as error:
            world.result.violation = f"{type(error).__name__}: {error}"
        return world.result


def _smaller(steps: tuple[Step, ...], index: int) -> list[tuple[Step, ...]]:
    head, step, tail = steps[:index], steps[index], steps[index + 1 :]
    plain = [(*head, replace(step, fault=None, rival=None), *tail)] if step.fault else []
    return [head + tail, *plain]


def shrink(client: Any, case: Scenario, invariant: str) -> Scenario:
    """Returns: Cenário sem passo ou falta removível que preserve a mesma invariante violada."""
    index = 0
    while index < len(case.steps):
        for steps in _smaller(case.steps, index):
            candidate = replace(case, steps=steps)
            if str(run(client, candidate).violation).startswith(f"{invariant}:"):
                case = candidate
                break
        else:
            index += 1
    return case


def explore(seed: int, count: int, length: int) -> tuple[Counter[str], str | None]:
    """Returns: Contadores somados e relatório reduzido da primeira violação, ou None."""
    client = dynamodb_client()
    seen: Counter[str] = Counter()
    for index in range(count):
        case = scenario(seed, index, length)
        result = run(client, case)
        seen += result.seen
        if result.violation is None:
            continue
        failing = replace(case, steps=case.steps[: result.executed])
        minimal = shrink(client, failing, result.violation.split(":")[0])
        lines = "\n".join(f"  {step}" for step in minimal.steps)
        report = (
            f"claim_simulation_seed={seed} index={index} skews={minimal.skews} "
            f"{run(client, minimal).violation}\n{lines}"
        )
        return seen, report
    return seen, None
