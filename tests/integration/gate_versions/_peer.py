"""Processo de uma versão do semáforo: executa comandos JSON sobre a tabela compartilhada."""

# ruff: noqa: E402
import json
import os
import sys
from datetime import datetime
from importlib.util import find_spec
from pathlib import Path

_PACKAGES = ("cnes_contracts", "cnes_domain", "cnes_infra")
_ROOT = Path(sys.argv[1]).resolve()
sys.path[:0] = [str(_ROOT / "packages" / name / "src") for name in _PACKAGES]

import boto3

import cnes_contracts
import cnes_domain
import cnes_domain.environment_gate as gate
import cnes_infra
from cnes_domain.environment_gate import (
    ConsumeExecutionAttempt,
    DispatchDeferred,
    ExecutionObservation,
    ExecutionPresence,
    PermitHolder,
    UnitAdmission,
    execution_period,
)
from cnes_domain.execution import StartRunExecution
from cnes_domain.kernel import TenantId
from cnes_domain.orchestration.dispatch_admission import (
    AdmissionDependencies,
    EnvironmentAdmission,
    dispatch_holder,
)
from cnes_domain.orchestration.dispatch_start import (
    StartAdmission,
    bind_started_dispatch,
    claim_dispatch_start,
)
from cnes_infra.billing.settings.settings import LOCAL_BILLING_SETTINGS
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

for _module in (cnes_contracts, cnes_domain, cnes_infra):
    if not Path(str(_module.__file__)).resolve().is_relative_to(_ROOT):
        raise SystemExit(f"wrong_source module={_module.__name__} file={_module.__file__}")

_TENANT = TenantId("354130")
_LEASE = 300


class Peer:
    def __init__(self, table: str) -> None:
        client = boto3.client(
            "dynamodb",
            endpoint_url=os.environ["DYNAMODB_ENDPOINT_URL"],
            region_name="us-east-1",
        )
        self.now = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
        self.observation = ExecutionObservation(ExecutionPresence.ABSENT, None)
        self.control = DynamoDBControlPlane(client, table, lambda: self.now, LOCAL_BILLING_SETTINGS)
        self.admission = EnvironmentAdmission(
            AdmissionDependencies(self.control, self, self.control),
            "prod",
            _LEASE,
        )

    def probe(self, dispatch_id: str) -> ExecutionObservation:
        return self.observation

    def dispatch(self, run: str):
        dispatch = self.control.get_run_dispatch(_TENANT, run)
        assert dispatch is not None
        request = StartRunExecution(
            tenant_id=_TENANT,
            run_id=run,
            wave_id=dispatch.wave_id,
            dispatch_id=dispatch.dispatch_id,
            unit_ids=dispatch.unit_ids,
            max_concurrency=1,
        )
        return dispatch, request

    def admit(self, run: str) -> dict:
        return self._admitted(dispatch_holder(*self.dispatch(run)))

    def rival(self) -> dict:
        return self._admitted(PermitHolder(_TENANT, "run-rival", "f" * 16))

    def _admitted(self, holder: PermitHolder) -> dict:
        outcome = self.admission.admit(holder, self.now)
        if isinstance(outcome, DispatchDeferred):
            return {"deferred": str(outcome.reason)}
        return {"token": outcome.token, "version": outcome.fence_version}

    def claim(self, run: str, token: int, version: int) -> str:
        dispatch, request = self.dispatch(run)
        attempt = StartAdmission(UnitAdmission("prod", token, version), self.now, _LEASE)
        claim = claim_dispatch_start(self.control, dispatch, request, attempt)
        return "deferred" if isinstance(claim, DispatchDeferred) else "claimed"

    def _claimed(self, run: str):
        dispatch, _ = self.dispatch(run)
        claim = dispatch.start_claim
        assert claim is not None
        admitted = UnitAdmission("prod", claim.permit_token, claim.fence_version)
        return dispatch, claim, admitted

    def bind(self, run: str, ref: str) -> str:
        dispatch, claim, admitted = self._claimed(run)
        self.admission.confirm(admitted, ref, self.now)
        attempt = StartAdmission(admitted, self.now, _LEASE)
        bind_started_dispatch(self.control, attempt.bind(dispatch, ref, claim))
        return "bound"

    def refuse(self, run: str) -> str:
        from cnes_domain.execution import ExecutionStartRefused
        from cnes_domain.orchestration.dispatch_compensation import record_refused_start

        dispatch, claim, admitted = self._claimed(run)
        command = StartAdmission(admitted, self.now, _LEASE).refuse(dispatch, claim)
        record_refused_start(self.control, command, ExecutionStartRefused("refused"))
        return "refused"

    def reconcile(
        self, presence: str = "ABSENT", ref: str | None = None, request: str | None = None
    ) -> str:
        self.observation = ExecutionObservation(ExecutionPresence[presence], ref, request)
        self.admission.reconcile(self.now)
        return "reconciled"

    def snapshot(self) -> dict:
        """Reconcilia sem escrever a liberação, que fica guardada para o replay."""
        captured = []
        self.control.release_unit_permit = lambda command: captured.append(command) or False
        try:
            self.admission.reconcile(self.now)
        finally:
            del self.control.release_unit_permit
        self.release = captured[0] if captured else None
        refund = getattr(self.release, "refund", None) is not None
        return {"captured": self.release is not None, "refund": refund}

    def replay(self) -> bool:
        assert self.release is not None
        return self.control.release_unit_permit(self.release)

    def consume(self, dispatch_id: str, token: int) -> str:
        period = execution_period(self.now)
        arguments = {"token": token} if hasattr(gate, "AttemptRefund") else {}
        command = ConsumeExecutionAttempt("prod", period, dispatch_id, self.now, **arguments)
        return str(self.control.consume_execution_attempt(command).status)


def _reply(value: object) -> None:
    sys.stdout.write(json.dumps(value) + "\n")
    sys.stdout.flush()


def _serve() -> None:
    peer = Peer(sys.argv[2])
    compensation = "cnes_domain.orchestration.dispatch_compensation"
    traits = {"compensates": find_spec(compensation) is not None}
    traits["refunds"] = hasattr(gate, "AttemptRefund")
    _reply(traits)
    for line in sys.stdin:
        command = json.loads(line)
        peer.now = datetime.fromisoformat(command.pop("now"))
        peer.observation = ExecutionObservation(ExecutionPresence.ABSENT, None)
        result = getattr(peer, command.pop("op"))(**command)
        _reply(result)


_serve()
