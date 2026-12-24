"""Pós-condição de PII no StageProcessor: vale para o serving de toda fonte."""

from __future__ import annotations

import json
from hashlib import sha256
from io import BytesIO
from typing import Any
from unittest.mock import Mock

import pytest

from apps.data_processor.tests.pipeline.test_stage_processor import (
    _COMPETENCIA,
    _NOW,
    _RUN_ID,
    _downstream_unit,
    _FakeControlPlane,
    _FakeObjectStore,
    _output_ref,
    _port,
    _predecessor_unit,
    _run,
)
from cnes_domain.control_plane.enums import RunStage
from cnes_domain.source_catalog.catalog import SourceCatalog
from cnes_domain.source_catalog.registry import build_source_catalog
from data_processor.orchestration.attempt_store import AttemptObjectStore
from data_processor.pipeline.source_registry import SourcePipeline, SourceRegistry
from data_processor.pipeline.stage_processor import StageProcessor

_PIPELINES = ("cnes", "sihd", "bpa", "sia")
_PII_VALUE = "12345678901"


class _Written(Exception):
    pass


def _materialize_document(dataset: str, document: dict[str, Any]) -> _FakeObjectStore:
    store = _FakeObjectStore()
    definition = build_source_catalog().for_pipeline(dataset)
    names = (definition.layout.reconciliation_filename, definition.layout.divergence_filename)
    refs = tuple(
        _output_ref(
            store,
            unit_id="unit-reconcile",
            layer="reconciliation",
            object_key=f"reconciliation/354130/{_COMPETENCIA}/{_RUN_ID}/{name}",
            manifest_id=f"out-{name}",
        )
        for name in names
    )
    upstream = _predecessor_unit("unit-reconcile", refs, stage=RunStage.RECONCILE)
    unit = _downstream_unit(RunStage.MATERIALIZE, (upstream.unit_id,), unit_id="unit-mat")

    def materialize(request: Any, scoped_store: Any) -> Any:
        payload = json.dumps(document).encode()
        scoped_store.put(request.target_keys[0], BytesIO(payload), sha256(payload).hexdigest())
        raise _Written

    bundle = SourcePipeline(
        definition=definition, normalize=Mock(), reconcile=Mock(), materialize=materialize
    )
    run = _run(dataset_name=dataset, dependencies=definition.dependencies)
    processor = StageProcessor(
        _port(_FakeControlPlane(run, (upstream,))),
        store,
        SourceRegistry(SourceCatalog((definition,)), (bundle,)),
        lambda: _NOW,
    )
    processor(unit, AttemptObjectStore(delegate=store, prefix="tmp/x"))
    return store


def _assert_rejected(dataset: str, document: dict[str, Any], field: str) -> None:
    with pytest.raises(ValueError, match=f"^pii_field_in_serving field={field}$") as error:
        _materialize_document(dataset, document)
    assert _PII_VALUE not in str(error.value)


@pytest.mark.parametrize("dataset", _PIPELINES)
def test_rejeita_pii_aninhada_em_lista_de_qualquer_fonte(dataset: str) -> None:
    document = {"estabelecimentos": [{"cnes": "1", "detalhe": {"Cpf": _PII_VALUE}}]}
    _assert_rejected(dataset, document, "Cpf")


@pytest.mark.parametrize(
    "field",
    [
        "cns",
        "cns_profissional",
        "cpf_hash",
        "nome",
        "nome_social",
        "NOME_PROF",
        "COD_CNS",
        "DATA_NASC",
        "prd_nmpac",
        "prd_dtnasc",
        "prd_cnspac",
        "prd_cnsmed",
        "bpi_cnsmed",
        "apa_cnsexe",
        "prd_end_pcnte",
        "AH_PACIENTE_NOME",
    ],
)
def test_rejeita_nome_de_campo_pii_canonico(field: str) -> None:
    _assert_rejected("bpa", {"linhas": [{field: _PII_VALUE}]}, field)


def test_aceita_contagem_de_divergencias_cnes_por_nome_de_campo() -> None:
    counts = {"CPF": 1, "NOME_PROFISSIONAL": 2, "NOME_SOCIAL": 3, "SEXO": 1}
    with pytest.raises(_Written):
        _materialize_document("cnes", {"divergence_counts": counts})


@pytest.mark.parametrize("dataset", ["sihd", "bpa", "sia"])
def test_rejeita_contagem_por_campo_pii_fora_do_cnes(dataset: str) -> None:
    _assert_rejected(dataset, {"divergence_counts": {"CPF": 1}}, "CPF")


@pytest.mark.parametrize(
    ("document", "field"),
    [
        ({"divergence_counts": {"CPF": _PII_VALUE}}, "CPF"),
        ({"divergence_counts": {"CNS": 1}}, "CNS"),
        ({"kpis": {"divergence_counts": {"CPF": 1}}}, "CPF"),
        ({"divergence_counts": {}, "NOME_PROFISSIONAL": _PII_VALUE}, "NOME_PROFISSIONAL"),
    ],
)
def test_rejeita_pii_no_cnes_fora_da_contagem_de_divergencias(
    document: dict[str, Any], field: str
) -> None:
    _assert_rejected("cnes", document, field)


@pytest.mark.parametrize("dataset", _PIPELINES)
def test_aceita_documento_de_serving_sem_pii(dataset: str) -> None:
    document = {"cnes": "1", "kpis": {"estabelecimentos": 1}, "por_cnes": [{"cnes": "1"}]}
    with pytest.raises(_Written):
        _materialize_document(dataset, document)
