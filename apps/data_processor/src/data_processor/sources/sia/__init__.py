"""Fachada de data_processor.sources.sia."""

from data_processor.sources.sia.normalize import normalize_sia
from data_processor.sources.sia.reconcile import reconcile_sia
from data_processor.sources.sia.serving import materialize_sia

__all__ = (
    "materialize_sia",
    "normalize_sia",
    "reconcile_sia",
)
