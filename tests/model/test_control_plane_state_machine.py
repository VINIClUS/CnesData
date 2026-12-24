"""Máquina de estados do control plane (transitions.py + adapter in-memory) contra modelo dict."""

from __future__ import annotations

from datetime import UTC, datetime
from itertools import product

import pytest
from hypothesis import strategies as st
from hypothesis.stateful import (
    Bundle,
    MultipleResults,
    RuleBasedStateMachine,
    initialize,
    invariant,
    multiple,
    rule,
)

from cnes_domain.control_plane.commands import TransitionRun
from cnes_domain.control_plane.entities import (
    Job,
    ManifestRef,
    OutboxEvent,
    Run,
    RunDependency,
    RunUnit,
)
from cnes_domain.control_plane.enums import JobState, RunStage, RunState, RunUnitState
from cnes_domain.control_plane.errors import Conflict, InvalidTransition
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.transitions import (
    transition_job,
    transition_run,
    transition_run_unit,
)
from cnes_domain.kernel.types import TenantId

# _HarnessState is the contract harness in-memory control plane (docs/quality.md); it has no
# public alias yet, so this suite depends on that name.
from packages.cnes_infra.tests.contracts.clock import MutableClock, _HarnessState

_TENANT = TenantId("354130")
_NOW = datetime(2026, 7, 15, 12, tzinfo=UTC)
_REQUIRED = ("CNES", "ST")
_BOOLS = (True, False)
_OPTIONAL = ("SIHD", "AIH")

_RUN_SPEC: dict[RunState, frozenset[RunState]] = {
    RunState.PLANNED: frozenset(
        {RunState.WAITING_INPUTS, RunState.PROCESSING, RunState.CANCEL_REQUESTED}
    ),
    RunState.WAITING_INPUTS: frozenset(
        {RunState.PROCESSING, RunState.FAILED, RunState.CANCEL_REQUESTED}
    ),
    RunState.PROCESSING: frozenset(
        {RunState.PUBLISHING, RunState.FAILED, RunState.CANCEL_REQUESTED}
    ),
    RunState.PUBLISHING: frozenset(
        {RunState.PUBLISHED, RunState.PUBLISHED_DEGRADED, RunState.FAILED}
    ),
    RunState.CANCEL_REQUESTED: frozenset({RunState.CANCELED}),
}
_JOB_SPEC: dict[JobState, frozenset[JobState]] = {
    JobState.PENDING: frozenset({JobState.LEASED}),
    JobState.LEASED: frozenset(
        {
            JobState.SUCCEEDED,
            JobState.FAILED_RETRYABLE,
            JobState.FAILED_FINAL,
            JobState.CANCEL_REQUESTED,
        }
    ),
    JobState.FAILED_RETRYABLE: frozenset({JobState.LEASED}),
    JobState.CANCEL_REQUESTED: frozenset({JobState.CANCELED}),
}
_UNIT_SPEC: dict[RunUnitState, frozenset[RunUnitState]] = {
    RunUnitState.PENDING: frozenset({RunUnitState.LEASED}),
    RunUnitState.LEASED: frozenset(
        {
            RunUnitState.SUCCEEDED,
            RunUnitState.SUCCEEDED_DEGRADED,
            RunUnitState.FAILED_RETRYABLE,
            RunUnitState.FAILED_FINAL,
        }
    ),
    RunUnitState.FAILED_RETRYABLE: frozenset({RunUnitState.LEASED}),
}
_UNIT_CANCELABLE = frozenset(
    {RunUnitState.PENDING, RunUnitState.LEASED, RunUnitState.FAILED_RETRYABLE}
)
_UNIT_GRAPH: dict[RunUnitState, frozenset[RunUnitState]] = {
    state: _UNIT_SPEC.get(state, frozenset())
    | ({RunUnitState.CANCELED} if state in _UNIT_CANCELABLE else set())
    for state in RunUnitState
}


def _caminho[S](spec: dict[S, frozenset[S]], origem: S, destino: S) -> list[S]:
    anteriores: dict[S, S] = {}
    fila = [origem]
    while fila and destino not in anteriores:
        atual = fila.pop(0)
        for vizinho in sorted(spec.get(atual, frozenset()), key=str):
            if vizinho not in anteriores and vizinho != origem:
                anteriores[vizinho] = atual
                fila.append(vizinho)
    caminho: list[S] = []
    while destino in anteriores:
        caminho.insert(0, destino)
        destino = anteriores[destino]
    return caminho


def _run(run_id: str) -> Run:
    dependencies = (
        RunDependency(source_type=_REQUIRED[0], file_subtype=_REQUIRED[1], required=True),
        RunDependency(source_type=_OPTIONAL[0], file_subtype=_OPTIONAL[1], required=False),
    )
    return Run(
        tenant_id=_TENANT,
        run_id=run_id,
        competencia="2026-07",
        dataset_name="gold",
        state=RunState.PLANNED,
        dependencies=dependencies,
        missing_sources=(),
        created_at=_NOW,
    )


def _job(job_id: str) -> Job:
    return Job(
        tenant_id=_TENANT,
        job_id=job_id,
        agent_id="agent-a",
        source_type="CNES",
        file_subtype="ST",
        competencia="2026-07",
        requested_snapshot_mode="FULL",
        state=JobState.PENDING,
        attempt=0,
        fencing_token=0,
        lease_owner=None,
        lease_until=None,
        result_manifest_id=f"manifest-{job_id}",
        result_manifest_key=f"raw/{_TENANT}/CNES/2026-07/{job_id}/manifest.json",
        error_code=None,
        created_at=_NOW,
    )


def _unit(unit_id: str, run_id: str, source: tuple[str, str], error_code: str | None) -> RunUnit:
    ref = ManifestRef(
        manifest_id=f"input-{unit_id}",
        manifest_key=f"raw/{_TENANT}/{source[0]}/2026-07/input-{unit_id}/manifest.json",
    )
    return RunUnit(
        tenant_id=_TENANT,
        run_id=run_id,
        unit_id=unit_id,
        stage=RunStage.NORMALIZE,
        source_type=source[0],
        file_subtype=source[1],
        partition="all",
        depends_on_unit_ids=(),
        input_manifests=(ref,),
        state=RunUnitState.PENDING,
        attempt=0,
        fencing_token=0,
        lease_owner=None,
        lease_until=None,
        dispatch_id=None,
        output_manifests=(),
        error_code=error_code,
    )


def _event(event_id: str, run_id: str) -> OutboxEvent:
    return OutboxEvent(
        tenant_id=_TENANT,
        event_id=event_id,
        event_type="run.transitioned",
        aggregate_id=run_id,
        payload={"event_id": event_id},
        created_at=_NOW,
        delivered_at=None,
    )


class ControlPlaneMachine(RuleBasedStateMachine):
    runs = Bundle("runs")
    jobs = Bundle("jobs")
    units = Bundle("units")

    def __init__(self) -> None:
        super().__init__()
        self.adapter = _HarnessState(MutableClock(_NOW))
        self.run_states: dict[str, RunState] = {}
        self.job_entities: dict[str, Job] = {}
        self.unit_entities: dict[str, RunUnit] = {}
        self.degradable: dict[str, bool] = {}
        self.events = 0

    @initialize(target=runs)
    def conferir_tabela_de_runs(self) -> MultipleResults[str]:
        run_ids = [self._nova_run() for _ in RunState]
        for run_id, destino in zip(run_ids, RunState, strict=True):
            self._levar_run(run_id, destino)
            run = self.adapter.get_run(_TENANT, run_id)
            assert run is not None
            for alvo in sorted(_RUN_SPEC.get(destino, frozenset())):
                assert transition_run(run, alvo).state is alvo
            self._recusar_runs_ilegais(run_id)
        return multiple(*run_ids)

    @initialize(target=jobs)
    def conferir_tabela_de_jobs(self) -> MultipleResults[str]:
        job_ids = [self._novo_job() for _ in JobState]
        for job_id, destino in zip(job_ids, JobState, strict=True):
            for alvo in _caminho(_JOB_SPEC, JobState.PENDING, destino):
                self._aplicar_job(job_id, alvo)
            for alvo in JobState:
                self._conferir_job(job_id, alvo)
        return multiple(*job_ids)

    @initialize(target=units)
    def conferir_tabela_de_unidades(self) -> MultipleResults[str]:
        unit_ids: list[str] = []
        for parent_state in (RunState.PROCESSING, RunState.CANCEL_REQUESTED):
            run_id = self._nova_run()
            self._levar_run(run_id, parent_state)
            for opcional, com_erro, destino in product(_BOOLS, _BOOLS, RunUnitState):
                unit_id = self._nova_unidade(run_id, opcional=opcional, com_erro=com_erro)
                for alvo in _caminho(_UNIT_GRAPH, RunUnitState.PENDING, destino):
                    self._aplicar_unidade(unit_id, alvo)
                self._conferir_unidade(unit_id)
                unit_ids.append(unit_id)
        return multiple(*unit_ids)

    @rule(target=runs)
    def criar_run(self) -> str:
        return self._nova_run()

    def _nova_run(self) -> str:
        run_id = f"run-{len(self.run_states)}"
        self.adapter.put_run(_run(run_id))
        self.run_states[run_id] = RunState.PLANNED
        return run_id

    @rule(run_id=runs, data=st.data())
    def avancar_run(self, run_id: str, data: st.DataObject) -> None:
        legais = sorted(_RUN_SPEC.get(self.run_states[run_id], frozenset()))
        if legais:
            self._aplicar_run(run_id, data.draw(st.sampled_from(legais)))

    @rule(run_id=runs, destino=st.sampled_from(RunState))
    def levar_run_ate(self, run_id: str, destino: RunState) -> None:
        self._levar_run(run_id, destino)

    def _levar_run(self, run_id: str, destino: RunState) -> None:
        for alvo in _caminho(_RUN_SPEC, self.run_states[run_id], destino):
            self._aplicar_run(run_id, alvo)

    @rule(run_id=runs)
    def recusar_runs_ilegais(self, run_id: str) -> None:
        self._recusar_runs_ilegais(run_id)

    def _recusar_runs_ilegais(self, run_id: str) -> None:
        for alvo in RunState:
            if alvo not in _RUN_SPEC.get(self.run_states[run_id], frozenset()):
                self._aplicar_run(run_id, alvo)

    @rule(run_id=runs, esperado=st.sampled_from(RunState), alvo=st.sampled_from(RunState))
    def recusar_estado_esperado_obsoleto(
        self, run_id: str, esperado: RunState, alvo: RunState
    ) -> None:
        if esperado is self.run_states[run_id]:
            return
        antes = self.adapter.get_run(_TENANT, run_id)
        command = TransitionRun(
            tenant_id=_TENANT, run_id=run_id, expected_state=esperado, new_state=alvo
        )
        with pytest.raises(Conflict) as error:
            self.adapter.transition_run(command, _event(f"stale-{self.events}", run_id))
        assert not isinstance(error.value, InvalidTransition)
        assert error.value.code is ErrorCode.RUN_STATE_CONFLICT
        assert self.adapter.get_run(_TENANT, run_id) == antes

    def _aplicar_run(self, run_id: str, alvo: RunState) -> None:
        atual = self.run_states[run_id]
        antes = self.adapter.get_run(_TENANT, run_id)
        command = TransitionRun(
            tenant_id=_TENANT, run_id=run_id, expected_state=atual, new_state=alvo
        )
        event = _event(f"event-{self.events}", run_id)
        if alvo not in _RUN_SPEC.get(atual, frozenset()):
            with pytest.raises(InvalidTransition):
                self.adapter.transition_run(command, event)
            assert self.adapter.get_run(_TENANT, run_id) == antes
            return
        assert self.adapter.transition_run(command, event).state is alvo
        self.run_states[run_id] = alvo
        self.events += 1

    @rule(target=jobs)
    def criar_job(self) -> str:
        return self._novo_job()

    def _novo_job(self) -> str:
        job_id = f"job-{len(self.job_entities)}"
        self.job_entities[job_id] = _job(job_id)
        return job_id

    @rule(job_id=jobs, data=st.data())
    def avancar_job(self, job_id: str, data: st.DataObject) -> None:
        legais = sorted(_JOB_SPEC.get(self.job_entities[job_id].state, frozenset()))
        if legais:
            self._aplicar_job(job_id, data.draw(st.sampled_from(legais)))

    def _conferir_job(self, job_id: str, alvo: JobState) -> None:
        job = self.job_entities[job_id]
        if alvo in _JOB_SPEC.get(job.state, frozenset()):
            assert transition_job(job, alvo).state is alvo
            return
        with pytest.raises(InvalidTransition):
            transition_job(job, alvo)

    def _aplicar_job(self, job_id: str, alvo: JobState) -> None:
        self._conferir_job(job_id, alvo)
        if alvo in _JOB_SPEC.get(self.job_entities[job_id].state, frozenset()):
            self.job_entities[job_id] = transition_job(self.job_entities[job_id], alvo)

    @rule(target=units, run_id=runs, opcional=st.booleans(), com_erro=st.booleans())
    def criar_unidade(self, run_id: str, opcional: bool, com_erro: bool) -> str:
        return self._nova_unidade(run_id, opcional=opcional, com_erro=com_erro)

    def _nova_unidade(self, run_id: str, *, opcional: bool, com_erro: bool) -> str:
        unit_id = f"unit-{len(self.unit_entities)}"
        source = _OPTIONAL if opcional else _REQUIRED
        error_code = "source_missing" if com_erro else None
        self.unit_entities[unit_id] = _unit(unit_id, run_id, source, error_code)
        self.degradable[unit_id] = opcional and com_erro
        return unit_id

    @rule(unit_id=units, data=st.data())
    def avancar_unidade(self, unit_id: str, data: st.DataObject) -> None:
        legais = [alvo for alvo in RunUnitState if self._unidade_legal(unit_id, alvo)]
        if legais:
            self._aplicar_unidade(unit_id, data.draw(st.sampled_from(legais)))

    @rule(unit_id=units)
    def recusar_unidades_ilegais(self, unit_id: str) -> None:
        self._recusar_unidades_ilegais(unit_id)

    def _recusar_unidades_ilegais(self, unit_id: str) -> None:
        for alvo in RunUnitState:
            if not self._unidade_legal(unit_id, alvo):
                self._aplicar_unidade(unit_id, alvo)

    def _conferir_unidade(self, unit_id: str) -> None:
        unit = self.unit_entities[unit_id]
        parent = self.adapter.get_run(_TENANT, unit.run_id)
        for alvo in RunUnitState:
            if self._unidade_legal(unit_id, alvo):
                assert transition_run_unit(unit, alvo, parent).state is alvo
        self._recusar_unidades_ilegais(unit_id)

    def _aplicar_unidade(self, unit_id: str, alvo: RunUnitState) -> None:
        unit = self.unit_entities[unit_id]
        parent = self.adapter.get_run(_TENANT, unit.run_id)
        if not self._unidade_legal(unit_id, alvo):
            with pytest.raises(InvalidTransition):
                transition_run_unit(unit, alvo, parent)
            return
        self.unit_entities[unit_id] = transition_run_unit(unit, alvo, parent)
        assert self.unit_entities[unit_id].state is alvo

    def _unidade_legal(self, unit_id: str, alvo: RunUnitState) -> bool:
        unit = self.unit_entities[unit_id]
        if alvo is RunUnitState.CANCELED and unit.state in _UNIT_CANCELABLE:
            return self.run_states[unit.run_id] is RunState.CANCEL_REQUESTED
        if alvo not in _UNIT_SPEC.get(unit.state, frozenset()):
            return False
        return alvo is not RunUnitState.SUCCEEDED_DEGRADED or self.degradable[unit_id]

    @invariant()
    def adapter_espelha_o_modelo(self) -> None:
        for run_id, state in self.run_states.items():
            run = self.adapter.get_run(_TENANT, run_id)
            assert run is not None
            assert run.state is state
        assert len(self.adapter.outbox) == self.events


TestMaquinaDoControlPlaneSegueATabelaDeTransicoes = ControlPlaneMachine.TestCase
