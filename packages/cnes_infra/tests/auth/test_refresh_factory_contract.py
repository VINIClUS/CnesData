"""Fábricas de refresh vazias falham antes da persistência no DynamoDB."""

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import boto3
from moto import mock_aws

from cnes_domain.ports.refresh_tokens import RefreshTokenStore
from cnes_domain.refresh_tokens import (
    RefreshTokenContext,
    RefreshTokenInput,
    RefreshTokenRecord,
    RefreshTokenUnavailable,
)
from cnes_domain.types import TenantId
from cnes_infra.auth.dynamodb_refresh_tokens import DynamoDBRefreshTokenStore

if TYPE_CHECKING:
    from botocore.client import BaseClient

_TABLE = "refresh-factory-contract"
_TENANT = TenantId("11111111-1111-4111-8111-111111111111")
_AGENT = "33333333-3333-4333-8333-333333333333"
_DIGEST = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
_INPUT = RefreshTokenInput(
    _AGENT,
    _TENANT,
    "factory-contract-host",
    datetime(2026, 1, 2, 3, tzinfo=UTC),
    datetime(2026, 1, 3, 3, tzinfo=UTC),
)
_WRITES = {
    "put_item",
    "update_item",
    "delete_item",
    "batch_write_item",
    "transact_write_items",
    "execute_statement",
    "batch_execute_statement",
    "execute_transaction",
}


class _DynamoBoundary:
    def __init__(self, client: Any) -> None:
        self.client = client
        self.attempts = 0

    def __getattr__(self, name: str) -> Any:
        operation = getattr(self.client, name)
        if not callable(operation):
            return operation

        def invoke(**request: Any) -> Any:
            if name in _WRITES:
                self.attempts += 1
            return operation(**request)

        return invoke

    def snapshot(self) -> list[dict[str, Any]]:
        return sorted(
            self.client.scan(TableName=_TABLE, ConsistentRead=True)["Items"],
            key=lambda item: (item["pk"]["S"], item["sk"]["S"]),
        )

    def store(self, factory: Callable[[], str]) -> RefreshTokenStore:
        return DynamoDBRefreshTokenStore(cast("BaseClient", self), _TABLE, factory)


@contextmanager
def _boundary() -> Iterator[_DynamoBoundary]:
    with mock_aws():
        client = boto3.client(
            "dynamodb",
            region_name="us-east-1",
            aws_access_key_id="testing",
            aws_secret_access_key="testing",  # noqa: S106
        )
        client.create_table(
            TableName=_TABLE,
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        yield _DynamoBoundary(client)


def _positive_control(boundary: _DynamoBoundary) -> None:
    store = boundary.store(lambda: "abc")
    assert store.create(_INPUT) == "abc"
    assert store.validate("abc", RefreshTokenContext(_TENANT, _INPUT.issued_at)) == (
        RefreshTokenRecord(
            _DIGEST,
            _AGENT,
            _TENANT,
            _INPUT.machine_fingerprint,
            _INPUT.issued_at,
            _INPUT.expires_at,
            None,
            None,
            0,
        )
    )
    assert boundary.snapshot()
    assert boundary.attempts > 0


def test_rejeita_segredo_vazio_antes_de_persistir(
    record_property: Callable[[str, object], None],
) -> None:
    with _boundary() as boundary:
        _positive_control(boundary)
        before = boundary.snapshot()
        attempts = boundary.attempts
        error = None
        try:
            boundary.store(lambda: "").create(_INPUT)
        except RefreshTokenUnavailable as unavailable:
            error = unavailable
        after = boundary.snapshot()
        record_property("native_before", json.dumps(before, sort_keys=True))
        record_property("native_after", json.dumps(after, sort_keys=True))
        record_property("persistence_attempts", boundary.attempts - attempts)
        record_property("public_error_args", repr(error.args if error else None))
        assert after == before
        assert boundary.attempts == attempts
        assert type(error) is RefreshTokenUnavailable
        assert error.args == ("operation=create_secret",)
