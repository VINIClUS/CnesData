"""Fachada de data_processor.sources.sihd."""

from data_processor.sources.sihd.normalize import normalize_sihd
from data_processor.sources.sihd.reconcile import reconcile_sihd
from data_processor.sources.sihd.serving import materialize_sihd

__all__ = (
    "materialize_sihd",
    "normalize_sihd",
    "reconcile_sihd",
)
