"""Catálogo de produção: a definição CNES e as definições das demais fontes."""

from cnes_domain.control_plane import RunDependency
from cnes_domain.source_catalog.bpa import BPA_DEFINITION
from cnes_domain.source_catalog.catalog import (
    PipelineDefinition,
    PipelineLayout,
    SourceCatalog,
    SubtypeLayout,
)
from cnes_domain.source_catalog.sia import SIA_DEFINITION
from cnes_domain.source_catalog.sihd import SIHD_DEFINITION


def build_source_catalog() -> SourceCatalog:
    cnes = PipelineDefinition(
        pipeline_id="cnes",
        source_types=("CNES_LOCAL", "CNES_NACIONAL"),
        dependencies=(
            RunDependency(source_type="CNES_LOCAL", file_subtype="CNES_VINCULO", required=True),
            RunDependency(source_type="CNES_NACIONAL", file_subtype="CNES_VINCULO", required=False),
        ),
        layout=PipelineLayout(
            normalized=(
                SubtypeLayout("CNES_LOCAL", "CNES_VINCULO", ("cnes_local.parquet",)),
                SubtypeLayout("CNES_NACIONAL", "CNES_VINCULO", ("cnes_nacional.parquet",)),
            ),
            reconciliation_filename="cnes.parquet",
            divergence_filename="cnes_divergences.parquet",
            serving_documents=("overview",),
        ),
    )
    return SourceCatalog((cnes, SIHD_DEFINITION, BPA_DEFINITION, SIA_DEFINITION))
