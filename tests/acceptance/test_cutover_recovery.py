"""Recuperação no runtime AWS pós-cutover: restart do processo, FULL+DELTA e gap até o resync."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
import pytest

from central_api.services.delta_policy import ResyncReason
from cnes_contracts import manifest_sha256
from cnes_contracts.manifests.raw import SourceType
from cnes_domain.control_plane.enums import JobState, RunStage, RunState, RunUnitState
from tests.acceptance._aws_acceptance import (
    CNES_FIXTURES,
    SharedExecutorSession,
    build_aws_runtime,
    drive_waves,
    launch_run,
    raw_manifest,
    read_unit_output,
    submit_raw,
)
from tests.integration.aws._harness import (
    COMPETENCIA,
    DATASET,
    NACIONAL,
    TENANT,
    accept_raw_job,
    active_dispatch,
    create_raw_job,
    drive_dispatch_units,
    launch_frozen_cnes_run,
    run_manifest_puts,
    units_of,
)

if TYPE_CHECKING:
    from central_api.services.raw_ingestion import RawAcceptance
    from cnes_contracts.manifests.raw import RawManifest
    from cnes_domain.control_plane.entities import Run, RunUnit
    from tests.integration.aws._harness import AwsTestRuntime

pytestmark = [pytest.mark.dynamodb_local, pytest.mark.s3_integration]

_AGENT = "agent-mig015-cdc"
_UPDATED_CPF = "90000000001"
_DELETED_CPF = "90000000002"
_UPDATED_CH_TOTAL = 44


@dataclass(frozen=True, slots=True)
class _Snapshot:
    snapshot_id: str
    frame: pl.DataFrame
    after: RawManifest | None = None
    sequence: int | None = None


def _full_frame() -> pl.DataFrame:
    return pl.read_parquet(CNES_FIXTURES / "cnes-local-v1.parquet")


def _delta_frame() -> pl.DataFrame:
    full = _full_frame()
    updated = full.filter(pl.col("CPF") == _UPDATED_CPF).with_columns(
        pl.lit(_UPDATED_CH_TOTAL, dtype=pl.Int64).alias("CH_TOTAL"),
        pl.lit("U").alias("_op"),
    )
    deleted = full.filter(pl.col("CPF") == _DELETED_CPF).with_columns(pl.lit("D").alias("_op"))
    return pl.concat([updated, deleted])


def _submit_local(
    runtime: AwsTestRuntime,
    snapshot: _Snapshot,
) -> tuple[RawManifest, RawAcceptance]:
    after = snapshot.after
    sequence = snapshot.sequence or (1 if after is None else after.sequence + 1)
    fields = {
        "manifest_version": 1,
        "manifest_id": f"cdc-{snapshot.snapshot_id}",
        "tenant_id": TENANT,
        "source_type": SourceType.CNES_LOCAL.value,
        "file_subtype": "CNES_VINCULO",
        "competencia": COMPETENCIA,
        "agent_id": _AGENT,
        "agent_version": "1.0.0",
        "schema_version": "cnes-profissional-v1",
        "snapshot_mode": "FULL" if after is None else "DELTA",
        "snapshot_id": snapshot.snapshot_id,
        "base_snapshot_id": None if after is None else after.snapshot_id,
        "sequence": sequence,
        "previous_manifest_sha256": None if after is None else manifest_sha256(after),
        "created_at": runtime.clock.now().isoformat().replace("+00:00", "Z"),
    }
    manifest, body = raw_manifest(fields, snapshot.frame)
    return manifest, submit_raw(runtime, manifest, body)


def _local_normalize_unit(runtime: AwsTestRuntime, run: Run) -> RunUnit:
    return next(
        unit
        for unit in units_of(runtime, run)
        if unit.stage is RunStage.NORMALIZE and unit.source_type == SourceType.CNES_LOCAL
    )


def _publish_cnes(runtime: AwsTestRuntime, run_id: str) -> tuple[Run, pl.DataFrame, RunUnit]:
    accept_raw_job(runtime, create_raw_job(runtime, NACIONAL))
    final, _ = drive_waves(runtime, launch_run(runtime, DATASET, COMPETENCIA, run_id))
    unit = _local_normalize_unit(runtime, final)
    return final, read_unit_output(runtime, unit), unit


def _assert_active(runtime: AwsTestRuntime, run: Run) -> None:
    pointer = runtime.api.control_plane.get_dataset_pointer(TENANT, DATASET)
    assert run.state is RunState.PUBLISHED
    assert pointer is not None
    assert pointer.version_id == run.run_id


def _assert_delta_applied(normalized: pl.DataFrame) -> None:
    rows = {row["CPF"]: row for row in normalized.to_dicts()}
    expected = set(_full_frame().get_column("CPF").to_list()) - {_DELETED_CPF}
    assert set(rows) == expected
    assert rows[_UPDATED_CPF]["CH_TOTAL"] == _UPDATED_CH_TOTAL
    assert "_op" not in normalized.columns


def test_reinicio_do_processo_retoma_o_run_ate_o_pointer(aws_runtime: AwsTestRuntime) -> None:
    run = launch_frozen_cnes_run(aws_runtime)
    drive_dispatch_units(aws_runtime, active_dispatch(aws_runtime, run))
    session = SharedExecutorSession(aws_runtime.resources, aws_runtime.step_functions)
    restarted = build_aws_runtime(aws_runtime.resources, aws_runtime.clock, session)

    resumed = restarted.processor.coordinator.resume(run.tenant_id, run.run_id)
    final, waves = drive_waves(restarted, run)

    assert restarted.processor.coordinator is not aws_runtime.processor.coordinator
    assert restarted.s3 is not aws_runtime.s3
    assert resumed.state is RunState.PROCESSING
    assert waves == ((RunStage.RECONCILE,), (RunStage.MATERIALIZE,))
    _assert_active(restarted, final)
    assert {(unit.state, unit.attempt) for unit in units_of(restarted, run)} == {
        (RunUnitState.SUCCEEDED, 1),
    }
    assert (run_manifest_puts(aws_runtime, run), run_manifest_puts(restarted, run)) == (0, 1)


def test_delta_sobre_full_reconstroi_o_normalizado_publicado(aws_runtime: AwsTestRuntime) -> None:
    full, full_result = _submit_local(aws_runtime, _Snapshot("full-1", _full_frame()))
    delta, delta_result = _submit_local(aws_runtime, _Snapshot("delta-2", _delta_frame(), full))

    final, normalized, unit = _publish_cnes(aws_runtime, "run-mig015-delta")

    assert (full_result.accepted, delta_result.accepted) == (True, True)
    assert {ref.manifest_id for ref in unit.input_manifests} == {
        full.manifest_id,
        delta.manifest_id,
    }
    _assert_active(aws_runtime, final)
    _assert_delta_applied(normalized)
    assert set(normalized.get_column("_source_snapshot_id").to_list()) == {"full-1"}


def test_gap_na_cadeia_exige_full_e_o_resync_volta_a_publicar(
    aws_runtime: AwsTestRuntime,
) -> None:
    full, _ = _submit_local(aws_runtime, _Snapshot("full-1", _full_frame()))
    gap, gap_result = _submit_local(aws_runtime, _Snapshot("delta-3", _delta_frame(), full, 3))
    _, blocked = _submit_local(aws_runtime, _Snapshot("delta-2", _delta_frame(), full))
    resync, resync_result = _submit_local(aws_runtime, _Snapshot("full-2", _full_frame()))
    delta, delta_result = _submit_local(aws_runtime, _Snapshot("delta-2b", _delta_frame(), resync))

    final, normalized, unit = _publish_cnes(aws_runtime, "run-mig015-resync")

    gap_job = aws_runtime.api.control_plane.get_job(TENANT, f"job-{gap.manifest_id}")
    assert gap_job is not None
    assert (gap_job.state, gap_job.error_code) == (JobState.FAILED_FINAL, "RAW_RESYNC_SEQUENCE_GAP")
    assert (gap_result.accepted, gap_result.full_resync_required, gap_result.reason) == (
        False,
        True,
        ResyncReason.SEQUENCE_GAP,
    )
    assert (blocked.accepted, blocked.reason) == (False, ResyncReason.AGENT_RESYNC_REQUIRED)
    assert (resync_result.accepted, delta_result.accepted) == (True, True)
    assert {ref.manifest_id for ref in unit.input_manifests} == {
        resync.manifest_id,
        delta.manifest_id,
    }
    _assert_active(aws_runtime, final)
    _assert_delta_applied(normalized)
    assert set(normalized.get_column("_source_snapshot_id").to_list()) == {"full-2"}
