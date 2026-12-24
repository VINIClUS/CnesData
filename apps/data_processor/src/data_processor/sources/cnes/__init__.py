"""Plugin CNES do data plane Parquet (normalize, reconcile, materialize)."""

from data_processor.sources.cnes.normalize_local import normalize_cnes_local
from data_processor.sources.cnes.normalize_nacional import normalize_cnes_nacional
from data_processor.sources.cnes.reconcile import reconcile_cnes
from data_processor.sources.cnes.serving import materialize_cnes

__all__ = (
    "materialize_cnes",
    "normalize_cnes_local",
    "normalize_cnes_nacional",
    "reconcile_cnes",
)
