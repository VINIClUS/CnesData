"""Fontes retidas SIHD/BPA/SIA no runtime AWS: três ondas até o pointer e paridade com o oráculo."""
from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from cnes_domain.control_plane.enums import RunStage, RunState
from data_processor.migration.equivalence import ComparisonStatus, compare_shadow_run
from data_processor.migration.flatten import flatten_payload
from tests.acceptance._aws_acceptance import (
    contract,
    drive_waves,
    launch_run,
    oracle,
    read_serving,
    seed_contract_dataset,
)
from tests.integration.aws._harness import (
    TENANT,
    recorded_start_requests,
    run_manifest_puts,
    seed_membership,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import Run
    from tests.integration.aws._harness import AwsTestRuntime

pytestmark = [pytest.mark.dynamodb_local, pytest.mark.s3_integration]

SOURCES = ("sihd", "bpa", "sia")
_THREE_WAVES = ((RunStage.NORMALIZE,), (RunStage.RECONCILE,), (RunStage.MATERIALIZE,))
_VOLATILE_RULES = {"MIG010-RUN-ID", "MIG010-GENERATED-AT"}
_USER = "user-mig015"


def _publish(runtime: AwsTestRuntime, dataset: str) -> tuple[Run, tuple[object, ...]]:
    seed_contract_dataset(runtime, dataset)
    competencia = contract().datasets[dataset].competencias[0]
    run = launch_run(runtime, dataset, competencia, f"run-mig015-{dataset}")
    return drive_waves(runtime, run)


@pytest.mark.parametrize("dataset", SOURCES)
def test_fonte_percorre_tres_ondas_ate_o_pointer_ativo(
    aws_runtime: AwsTestRuntime, dataset: str,
) -> None:
    final, waves = _publish(aws_runtime, dataset)

    assert waves == _THREE_WAVES
    assert final.state is RunState.PUBLISHED
    assert final.missing_sources == ()
    starts = recorded_start_requests(aws_runtime, final)
    assert len(starts) == 3
    assert len({start.wave_id for start in starts}) == 3
    assert run_manifest_puts(aws_runtime, final) == 1
    pointer = aws_runtime.api.control_plane.get_dataset_pointer(TENANT, dataset)
    assert pointer is not None
    assert pointer.version_id == final.run_id
    assert {unit.state.value for unit in aws_runtime.processor.control_plane.list_run_units(
        TENANT, final.run_id,
    )} == {"SUCCEEDED"}


@pytest.mark.parametrize("dataset", SOURCES)
def test_serving_publicado_bate_com_o_oraculo_congelado(
    aws_runtime: AwsTestRuntime, dataset: str,
) -> None:
    final, _ = _publish(aws_runtime, dataset)
    seed_membership(aws_runtime, TENANT, _USER)
    spec = contract().datasets[dataset]
    context = {"clock_z": aws_runtime.clock.now().strftime("%Y-%m-%dT%H:%M:%SZ")}
    serving = [item for item in spec.documents if item.candidate.layer == "serving"]
    assert serving

    for document in serving:
        name = document.candidate.leaf.removesuffix(".json")
        version_id, payload = read_serving(aws_runtime, dataset, name, _USER)
        legacy = flatten_payload(document.doc_id, oracle(spec, document.oracle), document.key_paths)
        candidate = flatten_payload(document.doc_id, payload, document.key_paths)
        compared = compare_shadow_run(
            contract=contract(), legacy=legacy, candidate=candidate,
            context=context | {"version_id": version_id},
        )

        assert version_id == final.run_id
        assert [item for item in compared if item.status is ComparisonStatus.MISMATCH] == []
        assert {item.rule_id for item in compared if item.rule_id} <= _VOLATILE_RULES
        assert sum(item.status is ComparisonStatus.MATCH for item in compared) > len(compared) / 2
