"""Audit sink em memória para testes da outbox."""

from cnes_domain.control_plane.entities import OutboxEvent
from cnes_domain.control_plane.errors import Conflict


class MemoryAuditSink:
    """Sink idempotente por event_id: reentrega igual é no-op, conteúdo divergente falha."""

    def __init__(self, records: dict[str, OutboxEvent]) -> None:
        self.records = records

    def append(self, event: OutboxEvent) -> None:
        existing = self.records.get(event.event_id)
        if existing is not None and existing != event:
            raise Conflict("event_id=immutable")
        self.records[event.event_id] = event
