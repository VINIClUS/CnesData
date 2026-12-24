"""Fachada de cnes_domain.contracts."""

from cnes_domain.contracts.columns import SCHEMA_EQUIPE, SCHEMA_ESTABELECIMENTO, SCHEMA_PROFISSIONAL
from cnes_domain.contracts.sihd_columns import SCHEMA_AIH

__all__ = (
    "SCHEMA_AIH",
    "SCHEMA_EQUIPE",
    "SCHEMA_ESTABELECIMENTO",
    "SCHEMA_PROFISSIONAL",
)
