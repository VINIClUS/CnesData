"""Casos de claim em que um concorrente escreve antes: o replay não pode aceitar o outro."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

import pytest

from cnes_domain.control_plane.errors import Conflict
from packages.cnes_infra.tests.contracts.claim_case import ClaimCase, outbox
from packages.cnes_infra.tests.contracts.claim_job_cases import (
    complete_command,
    fail_command,
    leased_job,
    manifest_of,
)
from packages.cnes_infra.tests.contracts.claim_unit_cases import fail_unit_command, leased_unit
from packages.cnes_infra.tests.contracts.clock import _TENANT, _claim_unit, _event

if TYPE_CHECKING:
    from packages.cnes_infra.tests.contracts.claim_case import ClaimFaults
    from packages.cnes_infra.tests.contracts.clock import MutableClock


def _retried_by_other(adapter: Any, clock: MutableClock, fence: int) -> Any:
    adapter.fail_job(fail_command("worker-a", fence), _event(f"handover-{fence}"))
    return leased_job(adapter, clock, "worker-b")


def _keeps_winner(adapter: Any, faults: ClaimFaults, race: tuple[Any, Any]) -> None:
    competitor, ours = race
    faults.preempt(competitor)
    with pytest.raises(Conflict):
        ours()


def _refuses_after(adapter: Any, faults: ClaimFaults, race: tuple[Any, Any]) -> None:
    competitor, ours = race
    faults.preempt(competitor)
    with pytest.raises(Conflict):
        ours()
    assert outbox(adapter).count(_event("stale")) == 0


def _conclusao_recusa_desfecho_de_outro(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    first = leased_job(adapter, clock).fencing_token
    failure = fail_command("worker-a", first)
    _refuses_after(
        adapter,
        faults,
        (
            lambda: adapter.fail_job(failure, _event("other-outcome")),
            lambda: adapter.complete_job(complete_command("worker-a", first), _event("stale")),
        ),
    )
    second = leased_job(adapter, clock).fencing_token
    stale = complete_command("worker-a", second)

    def handover() -> None:
        _retried_by_other(adapter, clock, second)

    _refuses_after(
        adapter, faults, (handover, lambda: adapter.complete_job(stale, _event("stale")))
    )
    holder = adapter.get_job(_TENANT, "job-a").fencing_token
    other = complete_command("worker-b", holder, manifest_of("other"))
    ours = complete_command("worker-b", holder)
    _keeps_winner(
        adapter,
        faults,
        (
            lambda: adapter.complete_job(other, _event("shared")),
            lambda: adapter.complete_job(ours, _event("shared")),
        ),
    )
    assert adapter.get_job(_TENANT, "job-a").result_manifest_id == manifest_of("other").manifest_id


def _falha_de_job_recusa_desfecho_de_outro(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    first = leased_job(adapter, clock).fencing_token
    other = fail_command("worker-a", first).model_copy(update={"error_code": "other"})
    ours = fail_command("worker-a", first)
    _refuses_after(
        adapter,
        faults,
        (
            lambda: adapter.fail_job(other, _event("other-outcome")),
            lambda: adapter.fail_job(ours, _event("stale")),
        ),
    )
    assert adapter.get_job(_TENANT, "job-a").error_code == "other"
    second = leased_job(adapter, clock).fencing_token

    def competitor() -> None:
        winner = _retried_by_other(adapter, clock, second)
        command = fail_command("worker-b", winner.fencing_token)
        adapter.fail_job(command, _event("foreign-failed"))

    stale = fail_command("worker-a", second)
    _refuses_after(adapter, faults, (competitor, lambda: adapter.fail_job(stale, _event("stale"))))
    third = leased_job(adapter, clock).fencing_token
    winner = fail_command("worker-a", third).model_copy(update={"error_code": "other"})
    _keeps_winner(
        adapter,
        faults,
        (
            lambda: adapter.fail_job(winner, _event("shared")),
            lambda: adapter.fail_job(fail_command("worker-a", third), _event("shared")),
        ),
    )
    assert adapter.get_job(_TENANT, "job-a").error_code == "other"


def _refused_unit_failure(adapter: Any, faults: ClaimFaults, race: tuple[Any, Any]) -> None:
    competitor, stale = race
    faults.preempt(competitor)
    with pytest.raises(Conflict):
        adapter.fail_run_unit(stale, _event("stale"))
    assert outbox(adapter).count(_event("stale")) == 0


def _falha_de_unidade_recusa_desfecho_de_outro(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    other = fail_unit_command(lease).model_copy(update={"error_code": "other"})
    _refused_unit_failure(
        adapter,
        faults,
        (lambda: adapter.fail_run_unit(other, _event("other-outcome")), fail_unit_command(lease)),
    )
    assert adapter.list_run_units(_TENANT, "run-a")[0].error_code == "other"
    second = _claim_unit(adapter, clock, dispatch.dispatch_id, "worker-a")
    stale = (dispatch.dispatch_id, "worker-a", second.fencing_token)

    def competitor() -> None:
        adapter.fail_run_unit(fail_unit_command(stale), _event("handover"))
        winner = _claim_unit(adapter, clock, dispatch.dispatch_id, "worker-b")
        foreign = (dispatch.dispatch_id, "worker-b", winner.fencing_token)
        adapter.fail_run_unit(fail_unit_command(foreign), _event("foreign-failed"))

    _refused_unit_failure(adapter, faults, (competitor, fail_unit_command(stale)))
    third = _claim_unit(adapter, clock, dispatch.dispatch_id, "worker-a")
    held = (dispatch.dispatch_id, "worker-a", third.fencing_token)
    won = fail_unit_command(held).model_copy(update={"error_code": "other"})
    _keeps_winner(
        adapter,
        faults,
        (
            lambda: adapter.fail_run_unit(won, _event("shared")),
            lambda: adapter.fail_run_unit(fail_unit_command(held), _event("shared")),
        ),
    )
    assert adapter.list_run_units(_TENANT, "run-a")[0].error_code == "other"


RACE_CASES: Final = (
    ClaimCase("conclusao_recusa_desfecho_de_outro", _conclusao_recusa_desfecho_de_outro),
    ClaimCase("falha_de_job_recusa_desfecho_de_outro", _falha_de_job_recusa_desfecho_de_outro),
    ClaimCase(
        "falha_de_unidade_recusa_desfecho_de_outro", _falha_de_unidade_recusa_desfecho_de_outro
    ),
)
