"""Fronteiras reais para o contrato de entrega da outbox."""

from dataclasses import dataclass, field
from datetime import timedelta
from threading import RLock
from typing import TYPE_CHECKING, Any

import boto3

from cnes_domain.control_plane.entities import OutboxEvent
from cnes_infra.audit.s3_object_lock_sink import S3ObjectLockAuditSink
from cnes_infra.billing.core.dynamodb_items import outbox_item
from cnes_infra.control_plane.dynamodb_codec import decode_model, encode_marker
from cnes_infra.control_plane.dynamodb_keys import entity_key, item_key, outbox_key
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.audit.memory_sink import MemoryAuditSink
from packages.cnes_infra.tests.contracts.clock import _NOW, _TENANT, _event
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import (
    _TABLE_NAME,
    _create_table,
)

if TYPE_CHECKING:
    from collections.abc import Callable


class SdkBoundary:
    def __init__(self, client: Any) -> None:
        self.client = client
        self._operation_lock = RLock()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.before: Callable[[str, dict[str, Any]], None] | None = None

    def __getattr__(self, name: str) -> Any:
        target = getattr(self.client, name)
        if not callable(target):
            return target

        def call(**request: Any) -> Any:
            with self._operation_lock:
                self.calls.append((name, dict(request)))
                if self.before is not None:
                    self.before(name, request)
                return target(**request)

        return call


class SinkBoundary:
    def __init__(self, sink: Any) -> None:
        self.sink = sink
        self.attempts: list[OutboxEvent] = []
        self.before: Callable[[OutboxEvent], None] | None = None

    def append(self, event: OutboxEvent) -> None:
        self.attempts.append(event)
        if self.before is not None:
            self.before(event)
        self.sink.append(event)


def evento(event_id: str, offset: int = 0) -> OutboxEvent:
    return _event(event_id, _NOW + timedelta(seconds=offset))


@dataclass
class OutboxHarness:
    client: Any = field(init=False)
    sdk: Any = field(init=False)
    adapter: Any = field(init=False)
    records: dict[str, OutboxEvent] = field(default_factory=dict[str, OutboxEvent], init=False)

    def __post_init__(self) -> None:
        self.client = boto3.client("dynamodb", region_name="us-east-1")
        _create_table(self.client)
        self.sdk = SdkBoundary(self.client)
        self.adapter = self.restart()

    def restart(self) -> Any:
        return DynamoDBControlPlane(self.sdk, _TABLE_NAME, lambda: _NOW)

    def put(self, event: OutboxEvent) -> None:
        self.client.put_item(TableName=_TABLE_NAME, Item=outbox_item(event))

    def stored(self, event_id: str) -> OutboxEvent:
        item = self.client.get_item(
            TableName=_TABLE_NAME, Key=item_key(*outbox_key(event_id)), ConsistentRead=True
        ).get("Item")
        assert item is not None, f"event_id={event_id} missing"
        return decode_model(item, OutboxEvent)

    def mutate(self, event: OutboxEvent | None, original_id: str) -> None:
        if event is None:
            self.client.delete_item(TableName=_TABLE_NAME, Key=item_key(*outbox_key(original_id)))
            return
        item = outbox_item(event) | item_key(*outbox_key(original_id))
        self.client.put_item(TableName=_TABLE_NAME, Item=item)

    def stale_candidate(self, state: str) -> None:
        base = evento("stale", -10)
        if state == "delivered":
            self.put(base)
            self.adapter.mark_outbox_delivered(base.event_id, _NOW)
        elif state == "position":
            self.put(evento("stale", 10))
        marker = encode_marker(
            "STALE_OUTBOX",
            entity_key(_TENANT, "STALE_OUTBOX", "marker"),
            outbox_key("stale"),
            {"gsi6pk": "OUTBOX#PENDING", "gsi6sk": f"{base.created_at.isoformat()}#stale"},
        )
        self.client.put_item(TableName=_TABLE_NAME, Item=marker)

    def sink(self, kind: str = "memory") -> SinkBoundary:
        if kind == "memory":
            return SinkBoundary(MemoryAuditSink(self.records))
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="cursor-audit", ObjectLockEnabledForBucket=True)
        return SinkBoundary(S3ObjectLockAuditSink(s3, "cursor-audit", 3650))

    def sink_records(self) -> list[OutboxEvent]:
        return list(self.records.values())

    def fail_marker_once(self, error: BaseException) -> None:
        remaining = [True]

        def fail() -> None:
            if remaining[0]:
                remaining[0] = False
                raise error

        def before_sdk(name: str, request: dict[str, Any]) -> None:
            if name == "transact_write_items" or (
                name == "update_item" and request.get("Key") == item_key(*outbox_key("first"))
            ):
                fail()

        self.sdk.before = before_sdk
