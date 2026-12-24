"""Sujeito do contrato do livro de cota: entradas reais sob moto, wire gravado e projeção."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any

import boto3
from moto import mock_aws

from cnes_domain.billing.core.models import BillingEnforcementMode
from cnes_domain.kernel.types import TenantId
from cnes_domain.runtime.profiles import BillingMode
from cnes_infra.billing.catalog.dynamodb_catalog import DynamoBillingCatalog
from cnes_infra.billing.core.dynamodb_items import encode_snapshot
from cnes_infra.billing.quota.dynamodb_quota_counters import DynamoCapacityCounters
from cnes_infra.billing.quota.dynamodb_quota_ledger import QuotaLedger
from cnes_infra.billing.revocation.dynamodb_revocation import DynamoRevocationStore
from cnes_infra.billing.settings.settings import BillingSettings
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.billing.billing_factories import (
    NOW,
    TABLE_NAME,
    create_table,
    make_create_command,
    put_tenant,
)
from packages.cnes_infra.tests.billing.quota_support import ACCOUNT, make_quota_snapshot
from packages.cnes_infra.tests.contracts.clock import MutableClock

LINKED = TenantId("tenant-a")
ENFORCE = BillingSettings(BillingMode.STRIPE, BillingEnforcementMode.ENFORCE, 0)
SHADOW = BillingSettings(BillingMode.STRIPE, BillingEnforcementMode.OFF, 0)
_WRITES = frozenset({"transact_write_items", "put_item", "update_item", "delete_item"})
_READS = frozenset({"get_item", "query"})
_COUNTER_ENTITIES = frozenset({"BILLINGUSAGE", "BILLINGPENDINGCAPACITY"})
_RESERVATION_ENTITIES = frozenset({"QUOTARESERVATION", "CAPACITYRESERVATION"})
_SETUP_ENTITIES = frozenset({"OUTBOXEVENT", "IDEMPOTENCYRECORD"})

type Request = dict[str, Any]
type RequestMutation = Callable[[str, Request], Request]
type ResponseMutation = Callable[[str, Request, Any], Any]


@dataclass(slots=True)
class Mutation:
    request: RequestMutation | None = None
    response: ResponseMutation | None = None


def canonical(operation: str, request: Request) -> str:
    """Returns: Linha JSON canônica (chaves ordenadas) de uma requisição DynamoDB."""
    return json.dumps([operation, request], sort_keys=True, separators=(",", ":"))


class WireRecorder:
    """Cliente DynamoDB que grava cada requisição de escrita e leitura antes de repassá-la."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.writes: list[str] = []
        self.reads: list[str] = []
        self.mutation = Mutation()
        self.races: dict[str, Callable[[], None]] = {}

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self.inner, name)
        if name not in _WRITES | _READS:
            return attribute

        def call(**request: Any) -> Any:
            log = self.writes if name in _WRITES else self.reads
            log.append(canonical(name, request))
            return self._forward(attribute, name, request)

        return call

    def _forward(self, attribute: Any, name: str, request: Request) -> Any:
        race = self.races.pop(name, None)
        if race is not None:
            race()
        mutation = self.mutation
        sent = request if mutation.request is None else mutation.request(name, request)
        response = attribute(**sent)
        if mutation.response is None:
            return response
        return mutation.response(name, sent, response)

    def digests(self) -> dict[str, str]:
        """Returns: sha256 do log canônico de escritas e de leituras."""
        return {
            "writes": hashlib.sha256("\n".join(self.writes).encode()).hexdigest(),
            "reads": hashlib.sha256("\n".join(self.reads).encode()).hexdigest(),
        }


def _payload(item: dict[str, Any]) -> dict[str, Any]:
    return json.loads(item["payload"]["S"])


def _numbers(item: dict[str, Any]) -> dict[str, int]:
    return {name: int(value["N"]) for name, value in item.items() if "N" in value}


@dataclass(frozen=True, slots=True)
class LedgerView:
    """Projeção do estado gravado, lida do JSON bruto e sem o codec do ledger."""

    reservations: dict[str, dict[str, Any]]
    counters: dict[str, dict[str, int]]
    events: tuple[tuple[str, dict[str, Any]], ...]
    companions: dict[str, dict[str, Any]]
    idempotency: tuple[str, ...]

    def reservation(self, reservation_id: str) -> dict[str, Any]:
        return self.reservations[reservation_id]

    def counter(self, sort_key: str, attribute: str) -> int:
        return next(
            values.get(attribute, 0)
            for key, values in self.counters.items()
            if key.endswith(f"|{sort_key}")
        )

    def event_types(self) -> list[str]:
        return [event_type for event_type, _ in self.events]

    def event(self, event_type: str) -> dict[str, Any]:
        return next(data for kind, data in self.events if kind == event_type)


def _scan(client: Any) -> list[dict[str, Any]]:
    return client.scan(TableName=TABLE_NAME, ConsistentRead=True)["Items"]


def _identity(item: dict[str, Any]) -> tuple[str, str]:
    return item["pk"]["S"], item["sk"]["S"]


def observe(client: Any, setup: frozenset[tuple[str, str]]) -> LedgerView:
    """Returns: Estado gravado (leitura forte), sem os eventos e a idempotência do setup."""
    items = [
        item
        for item in _scan(client)
        if item["entity"]["S"] not in _SETUP_ENTITIES or _identity(item) not in setup
    ]
    reservations: dict[str, dict[str, Any]] = {}
    counters: dict[str, dict[str, int]] = {}
    events: list[tuple[str, dict[str, Any]]] = []
    companions: dict[str, dict[str, Any]] = {}
    idempotency: list[str] = []
    for item in items:
        entity = item["entity"]["S"]
        if entity in _RESERVATION_ENTITIES:
            data = _payload(item)
            reservations[data["reservation_id"]] = data
        elif entity in _COUNTER_ENTITIES:
            counters[f"{item['pk']['S']}|{item['sk']['S']}"] = _numbers(item)
        elif entity == "OUTBOXEVENT":
            data = _payload(item)
            events.append((data["event_type"], data["payload"]))
        elif entity == "RUNBILLINGSTATE":
            data = _payload(item)
            companions[data["run_id"]] = data
        elif entity == "IDEMPOTENCYRECORD":
            idempotency.append(item["sk"]["S"])
    ordered = tuple(sorted(events, key=lambda event: canonical(*event)))
    return LedgerView(reservations, counters, ordered, companions, tuple(sorted(idempotency)))


@dataclass(slots=True)
class QuotaSubject:
    """Entradas reais do livro de cota sobre um cliente gravado; o raw não grava."""

    raw: Any
    wire: WireRecorder
    clock: MutableClock
    setup: frozenset[tuple[str, str]]

    @property
    def quota(self) -> QuotaLedger:
        return QuotaLedger(self.wire, TABLE_NAME, self.clock.now)

    @property
    def store(self) -> DynamoRevocationStore:
        return DynamoRevocationStore(
            self.wire,
            TABLE_NAME,
            DynamoDBControlPlane(self.wire, TABLE_NAME, self.clock.now),
            self.clock.now,
        )

    @property
    def capacity(self) -> DynamoCapacityCounters:
        return DynamoCapacityCounters(self.wire, TABLE_NAME)

    @property
    def catalog(self) -> DynamoBillingCatalog:
        return DynamoBillingCatalog(self.wire, TABLE_NAME, self.clock.now)

    def plane(self, settings: BillingSettings = ENFORCE) -> DynamoDBControlPlane:
        return DynamoDBControlPlane(self.wire, TABLE_NAME, self.clock.now, billing=settings)

    def observe(self) -> LedgerView:
        return observe(self.raw, self.setup)

    def seed_snapshot(self, **changes: Any) -> None:
        snapshot = replace(make_quota_snapshot(), **changes)
        self.raw.put_item(TableName=TABLE_NAME, Item=encode_snapshot(snapshot))

    def race(self, operation: str, **changes: Any) -> None:
        """Regrava o snapshot logo antes da próxima chamada da operação, fora do wire."""
        self.wire.races[operation] = lambda: self.seed_snapshot(**changes)

    def delete(self, key: tuple[str, str]) -> None:
        self.raw.delete_item(TableName=TABLE_NAME, Key=item_key(*key))

    def put_tenant(self, tenant_id: TenantId) -> None:
        put_tenant(self.raw, tenant_id)

    def stored(self, key: tuple[str, str]) -> dict[str, Any] | None:
        response = self.raw.get_item(TableName=TABLE_NAME, Key=item_key(*key), ConsistentRead=True)
        return response.get("Item")


def prepare_table(client: Any) -> None:
    """Cria a tabela, a conta (com o tenant vinculado e a capacidade semeada) e o snapshot."""
    create_table(client)
    put_tenant(client, LINKED)
    catalog = DynamoBillingCatalog(client, TABLE_NAME, MutableClock(NOW).now)
    catalog.create_account(make_create_command(ACCOUNT, LINKED))
    client.put_item(TableName=TABLE_NAME, Item=encode_snapshot(make_quota_snapshot()))


@contextmanager
def open_subject() -> Iterator[QuotaSubject]:
    """Abre uma tabela moto preparada e o sujeito sobre ela."""
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        prepare_table(client)
        setup = frozenset(_identity(item) for item in _scan(client))
        yield QuotaSubject(client, WireRecorder(client), MutableClock(NOW), setup)
