"""Fachada de cnes_domain.outbox."""

from cnes_domain.outbox.dispatcher import DispatchResult, dispatch_once
from cnes_domain.outbox.sink import AuditSinkPort

__all__ = (
    "AuditSinkPort",
    "DispatchResult",
    "dispatch_once",
)
