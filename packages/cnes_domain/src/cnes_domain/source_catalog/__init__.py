"""Fachada de cnes_domain.source_catalog."""

from cnes_domain.source_catalog.bpa import BPA_DEFINITION, BPA_DEPENDENCIES, BPA_LAYOUT
from cnes_domain.source_catalog.catalog import (
    PipelineDefinition,
    PipelineLayout,
    SourceCatalog,
    SubtypeLayout,
)
from cnes_domain.source_catalog.registry import build_source_catalog
from cnes_domain.source_catalog.sia import SIA_DEFINITION, SIA_DEPENDENCIES, SIA_LAYOUT
from cnes_domain.source_catalog.sihd import SIHD_DEFINITION, SIHD_DEPENDENCIES, SIHD_LAYOUT

__all__ = (
    "BPA_DEFINITION",
    "BPA_DEPENDENCIES",
    "BPA_LAYOUT",
    "SIA_DEFINITION",
    "SIA_DEPENDENCIES",
    "SIA_LAYOUT",
    "SIHD_DEFINITION",
    "SIHD_DEPENDENCIES",
    "SIHD_LAYOUT",
    "PipelineDefinition",
    "PipelineLayout",
    "SourceCatalog",
    "SubtypeLayout",
    "build_source_catalog",
)
