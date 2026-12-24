"""Adapters públicos de ingestão de fontes oficiais."""

from cnes_infra.ingestion.datasus_cnes_raw import DatasusCnesRawAdapter
from cnes_infra.ingestion.datasus_cnes_transport import DatasusCnesRequest

__all__ = (
    "DatasusCnesRawAdapter",
    "DatasusCnesRequest",
)
