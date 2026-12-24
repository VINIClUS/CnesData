"""Plugin BPA-Mag do data plane Parquet (normalize, reconcile, materialize)."""

from data_processor.sources.bpa.normalize import normalize_bpa
from data_processor.sources.bpa.reconcile import reconcile_bpa
from data_processor.sources.bpa.serving import materialize_bpa

__all__ = (
    "materialize_bpa",
    "normalize_bpa",
    "reconcile_bpa",
)
