"""Runtime AWS sobre os emuladores, raw semeado pelo contrato v1 e condução das ondas (MIG-015)."""
from __future__ import annotations

import json
from functools import cache
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import httpx
import polars as pl

from central_api.composition import build_runtime
from central_api.services.raw_ingestion import RegisterRawManifest
from central_api.serving.aws_signed import SignedServingRequest
from cnes_contracts.manifests.outputs import OutputManifest
from cnes_contracts.manifests.raw import RawManifest
from cnes_domain.control_plane.commands import ClaimJob
from cnes_domain.control_plane.entities import Agent, Job, OutboxEvent, Run
from cnes_domain.control_plane.enums import AgentState, JobState, RunState
from cnes_domain.ports.serving import ServingRequest
from cnes_domain.types import TenantId
from cnes_infra.aws.processor_settings import AwsRecoverySettings, AwsUnitSettings
from cnes_infra.billing import BillingSettings
from data_processor.aws_composition import (
    AwsExecutionPolicy,
    build_aws_recovery_runtime,
    build_aws_unit_runtime,
)
from data_processor.migration.equivalence import parse_contract
from data_processor.orchestration.attempt_store import attempt_object_key, unit_attempt_prefix
from data_processor.orchestration.coordinator import noop_execution_started
from tests.integration.aws._doubles import RecordingSession
from tests.integration.aws._harness import (
    LEASE_SECONDS,
    TENANT,
    AwsTestRuntime,
    active_dispatch,
    drive_dispatch_units,
    recovery_runtime_values,
    runtime_values,
    stages,
)
from tests.integration.aws._processor_view import processor_view

if TYPE_CHECKING:
    from boto3.session import Session

    from central_api.composition import AwsApiServices
    from central_api.services.raw_ingestion import RawAcceptance
    from cnes_domain.control_plane.entities import RunUnit
    from cnes_domain.control_plane.enums import RunStage
    from data_processor.migration.equivalence import (
        DatasetSpec,
        EquivalenceContract,
        OracleRef,
        RawInput,
    )
    from packages.cnes_infra.tests.contracts.clock import MutableClock
    from tests.integration.aws._harness import EmulatorResources

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "docs" / "fixtures" / "migration" / "equivalence-contract-v1.json"
CNES_FIXTURES = ROOT / "docs" / "fixtures" / "data-plane"
_MAX_WAVES = 8
_DTYPES: dict[str, type[pl.DataType]] = {
    "String": pl.String, "Int64": pl.Int64, "Float64": pl.Float64,
}

type Waves = tuple[tuple[RunStage, ...], ...]


class SharedExecutorSession(RecordingSession):
    """Sessão nova de processo, mas com o mesmo serviço Step Functions externo."""

    def __init__(self, resources: EmulatorResources, step_functions: Any) -> None:
        base = RecordingSession.for_emulator(resources.audit_bucket)
        super().__init__(base._delegate, resources.audit_bucket)
        self._step_functions = step_functions

    def _wrap(self, service_name: str, client: Any) -> Any:
        if service_name == "stepfunctions":
            return self._step_functions
        return super()._wrap(service_name, client)


def build_aws_runtime(
    resources: EmulatorResources, clock: MutableClock, session: RecordingSession,
) -> AwsTestRuntime:
    values = runtime_values(resources)
    boto = cast("Session", session)
    policy = AwsExecutionPolicy(BillingSettings.from_mapping(values), noop_execution_started)
    unit = build_aws_unit_runtime(AwsUnitSettings.from_mapping(values), boto, clock.now, policy)
    recovery = build_aws_recovery_runtime(
        AwsRecoverySettings.from_mapping(recovery_runtime_values(resources)), boto, clock.now,
        policy,
    )
    return AwsTestRuntime(
        api=build_runtime("aws", values, boto), processor=processor_view(unit, recovery),
        clock=clock, resources=resources, s3=session.client("s3"),
        step_functions=session.client("stepfunctions"), dynamodb=session.client("dynamodb"),
    )


@cache
def contract() -> EquivalenceContract:
    return parse_contract(CONTRACT.read_bytes())


def oracle(spec: DatasetSpec, ref: OracleRef) -> Any:
    data: Any = json.loads((ROOT / spec.oracle_dir / ref.file).read_text(encoding="utf-8"))
    for segment in ref.path:
        data = data[segment]
    return data


def parquet_bytes(frame: pl.DataFrame) -> bytes:
    output = BytesIO()
    frame.write_parquet(output)
    return output.getvalue()


def _contract_frame(spec: DatasetSpec, raw: RawInput) -> pl.DataFrame:
    if raw.rows is None:
        return pl.read_parquet(ROOT / spec.oracle_dir / raw.file)
    dtypes = {name: _DTYPES[dtype] for name, dtype in raw.dtypes.items()}
    return pl.DataFrame(oracle(spec, raw.rows), schema_overrides=dtypes)


def raw_manifest(fields: dict[str, Any], frame: pl.DataFrame) -> tuple[RawManifest, bytes]:
    body = parquet_bytes(frame)
    key = (
        f"raw/{fields['tenant_id']}/{fields['source_type']}/{fields['competencia']}/"
        f"{fields['snapshot_id']}/data.parquet"
    )
    manifest = RawManifest.model_validate_json(json.dumps({
        **fields, "object_key": key, "object_sha256": sha256(body).hexdigest(),
        "size_bytes": len(body), "row_count": frame.height,
    }))
    return manifest, body


def _event(tenant_id: TenantId, event_id: str, runtime: AwsTestRuntime) -> OutboxEvent:
    return OutboxEvent(
        tenant_id=tenant_id, event_id=event_id, event_type="mig015.seeded",
        aggregate_id=event_id, payload={}, created_at=runtime.clock.now(), delivered_at=None,
    )


def _create_job(runtime: AwsTestRuntime, manifest: RawManifest) -> Job:
    control_plane, now = runtime.api.control_plane, runtime.clock.now()
    tenant_id = TenantId(manifest.tenant_id)
    control_plane.put_agent(Agent(
        tenant_id=tenant_id, agent_id=manifest.agent_id, state=AgentState.ACTIVE,
        version=manifest.agent_version, certificate_fingerprint="b" * 64, last_seen_at=None,
        created_at=now,
    ))
    return control_plane.create_job(Job(
        tenant_id=tenant_id, job_id=f"job-{manifest.manifest_id}",
        agent_id=manifest.agent_id, source_type=manifest.source_type.value,
        file_subtype=manifest.file_subtype, competencia=manifest.competencia,
        requested_snapshot_mode=manifest.snapshot_mode.value, state=JobState.PENDING,
        attempt=0, fencing_token=0, lease_owner=None, lease_until=None,
        result_manifest_id=None, result_manifest_key=None, error_code=None, created_at=now,
    ), _event(tenant_id, f"job.created:{manifest.manifest_id}", runtime))


def submit_raw(runtime: AwsTestRuntime, manifest: RawManifest, body: bytes) -> RawAcceptance:
    """Edge simulado: grava o objeto, cria e reclama o job e registra o manifest raw."""
    runtime.api.object_store.put(manifest.object_key, BytesIO(body), manifest.object_sha256)
    job = _create_job(runtime, manifest)
    claimed = runtime.api.control_plane.claim_job(ClaimJob(
        tenant_id=job.tenant_id, job_id=job.job_id, owner=job.agent_id,
        now=runtime.clock.now(), lease_seconds=LEASE_SECONDS,
    ))
    assert claimed is not None, "raw_job_claim=missing"
    return runtime.api.raw_ingestion.register(RegisterRawManifest(
        tenant_id=job.tenant_id, agent_id=job.agent_id, job_id=job.job_id, owner=job.agent_id,
        fencing_token=claimed.fencing_token, manifest=manifest,
        manifest_bytes=manifest.model_dump_json(exclude_none=False, by_alias=False).encode(),
        now=runtime.clock.now(),
    ))


def seed_contract_dataset(runtime: AwsTestRuntime, dataset: str) -> tuple[RawManifest, ...]:
    spec = contract().datasets[dataset]
    seeded: list[RawManifest] = []
    for raw in spec.raw_inputs:
        manifest, body = raw_manifest(dict(raw.manifest), _contract_frame(spec, raw))
        acceptance = submit_raw(runtime, manifest, body)
        assert acceptance.accepted, f"raw_rejected manifest_id={manifest.manifest_id}"
        seeded.append(manifest)
    return tuple(seeded)


def launch_run(runtime: AwsTestRuntime, dataset: str, competencia: str, run_id: str) -> Run:
    definition = runtime.api.source_catalog.for_pipeline(dataset)
    runtime.api.control_plane.put_run(Run(
        tenant_id=TENANT, run_id=run_id, competencia=competencia, dataset_name=dataset,
        state=RunState.PLANNED, dependencies=definition.dependencies, missing_sources=(),
        created_at=runtime.clock.now(),
    ))
    return runtime.api.run_planning.launch(TENANT, run_id).run


def drive_waves(runtime: AwsTestRuntime, run: Run) -> tuple[Run, Waves]:
    """Executa cada onda ativa com o unit handler real até o run sair de PROCESSING."""
    waves: list[tuple[RunStage, ...]] = []
    for _ in range(_MAX_WAVES):
        dispatch = active_dispatch(runtime, run)
        waves.append(stages(runtime, run, dispatch.unit_ids))
        drive_dispatch_units(runtime, dispatch)
        result = runtime.processor.coordinator.resume(run.tenant_id, run.run_id)
        if result.state is not RunState.PROCESSING:
            final = runtime.processor.control_plane.get_run(run.tenant_id, run.run_id)
            return cast("Run", final), tuple(waves)
    raise AssertionError("run_terminal=unreached")


def read_serving(
    runtime: AwsTestRuntime, dataset: str, document: str, user_id: str,
) -> tuple[str, Any]:
    """Lê o documento pelo caminho do dashboard: grant do pointer ativo e GET da URL assinada."""
    services = cast("AwsApiServices", runtime.api.services)
    access = ServingRequest(user_id=user_id, tenant_id=TENANT, dataset_name=dataset)
    grant = services.serving_access.grant(
        SignedServingRequest(access=access, relative_name=f"{document}.json"),
        runtime.clock.now(),
    )
    with httpx.Client(trust_env=False, follow_redirects=False) as client:
        response = client.get(grant.url)
    assert response.status_code == 200, f"serving_get status={response.status_code}"
    return grant.version_id, response.json()


def read_unit_output(runtime: AwsTestRuntime, unit: RunUnit) -> pl.DataFrame:
    """Lê o Parquet do primeiro output de uma unidade no prefixo da tentativa."""
    store = runtime.api.object_store
    with store.open(unit.output_manifests[0].manifest_key) as stream:
        manifest = OutputManifest.model_validate_json(stream.read())
    with store.open(attempt_object_key(unit_attempt_prefix(unit), manifest.object_key)) as stream:
        return pl.read_parquet(BytesIO(stream.read()))
