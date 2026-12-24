"""Testes do wiring de fontes do data_processor."""

from __future__ import annotations

from typing import Any, cast
from unittest.mock import Mock, patch

import pytest

from cnes_contracts.manifests.processing import NormalizeRequest
from cnes_contracts.manifests.raw import SourceType
from cnes_domain.control_plane.entities import RunDependency
from cnes_domain.source_catalog.catalog import PipelineLayout, SubtypeLayout
from cnes_domain.source_catalog.registry import build_source_catalog
from data_processor.processor_wiring import (
    UnsupportedSourceType,
    build_source_registry,
    normalize_cnes,
)


def test_registry_cnes_expoe_um_bundle_para_as_duas_fontes():
    catalog = build_source_catalog()
    registry = build_source_registry(catalog)

    local = registry.for_source(SourceType.CNES_LOCAL)
    nacional = registry.for_source(SourceType.CNES_NACIONAL)

    assert local is nacional
    assert registry.for_pipeline("cnes") is local
    assert local.pipeline_id == "cnes"
    assert local.definition is catalog.for_pipeline("cnes")
    assert local.source_types == ("CNES_LOCAL", "CNES_NACIONAL")
    assert local.dependencies == (
        RunDependency(source_type="CNES_LOCAL", file_subtype="CNES_VINCULO", required=True),
        RunDependency(source_type="CNES_NACIONAL", file_subtype="CNES_VINCULO", required=False),
    )
    assert local.layout == PipelineLayout(
        normalized=(
            SubtypeLayout("CNES_LOCAL", "CNES_VINCULO", ("cnes_local.parquet",)),
            SubtypeLayout("CNES_NACIONAL", "CNES_VINCULO", ("cnes_nacional.parquet",)),
        ),
        reconciliation_filename="cnes.parquet",
        divergence_filename="cnes_divergences.parquet",
        serving_documents=("overview",),
    )


def test_build_source_registry_usa_catalogo_default_quando_none():
    registry = build_source_registry()

    assert registry.for_pipeline("cnes") is not None


def test_normalize_cnes_delega_cnes_nacional_ao_normalizador_nacional():
    request = NormalizeRequest.model_construct(source_type=SourceType.CNES_NACIONAL)
    result = Mock()

    with patch(
        "data_processor.processor_wiring.normalize_cnes_nacional",
        return_value=result,
    ) as nacional:
        assert normalize_cnes(request, store=cast("Any", None)) is result

    nacional.assert_called_once_with(request, None)


def test_normalize_cnes_rejeita_source_type_desconhecido():
    request = NormalizeRequest.model_construct(source_type="SIHD")

    with pytest.raises(UnsupportedSourceType):
        normalize_cnes(request, store=cast("Any", None))


@pytest.mark.parametrize(
    ("source_type", "pipeline_id"),
    [
        (SourceType.CNES_LOCAL, "cnes"),
        (SourceType.CNES_NACIONAL, "cnes"),
        (SourceType.SIHD, "sihd"),
        (SourceType.BPA_MAG, "bpa"),
        (SourceType.SIA_LOCAL, "sia"),
    ],
)
def test_registry_resolve_as_cinco_fontes(source_type, pipeline_id):
    registry = build_source_registry()

    assert registry.for_source(source_type).pipeline_id == pipeline_id
