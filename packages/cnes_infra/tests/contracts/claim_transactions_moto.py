"""Adapter DynamoDB sob moto com faltas de transporte armáveis e registro das escritas."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, cast

import boto3
from botocore.exceptions import ClientError, ReadTimeoutError
from moto import mock_aws

from cnes_domain.control_plane.environment_gate import PermitHolder, UnitPermit
from cnes_infra.control_plane.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.contracts.clock import _NOW, MutableClock
from packages.cnes_infra.tests.contracts.environment_gate_moto import semaphore_item
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import (
    _TABLE_NAME,
    _create_table,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from cnes_domain.control_plane.commands import ClaimRunDispatchStart

    type MotoSubject = tuple[DynamoDBControlPlane, MutableClock, MotoFaults]

_ENDPOINT: Final = "https://dynamodb.us-east-1.amazonaws.com"
_WRITES: Final = ("put_item", "update_item", "delete_item")


def _client_error(code: str, reasons: list[dict[str, str]] | None = None) -> ClientError:
    response: dict[str, Any] = {
        "Error": {"Code": code, "Message": code},
        "ResponseMetadata": {"HTTPStatusCode": 400},
    }
    if reasons is not None:
        response["CancellationReasons"] = reasons
    return ClientError(cast("Any", response), "TransactWriteItems")


class FaultyClient:
    """Cliente moto com a falta armada, o registro das escritas e o ClientRequestToken.

    Como o DynamoDB, repetir uma transação aplicada com o mesmo token e os mesmos itens
    devolve sucesso sem reaplicar; o moto não implementa essa idempotência.
    """

    def __init__(self, client: Any) -> None:
        self.client = client
        self.armed: list[str] = []
        self.writes: list[dict[str, Any]] = []
        self.competitors: list[Callable[[], object]] = []
        self._tokens: dict[str, Any] = {}

    def transact_write_items(self, **request: Any) -> Any:
        """Executa a transação sob a falta armada, se houver."""
        if self.competitors:
            self.competitors.pop()()
        self.writes.append({"operation": "transact_write_items", **request})
        fault = self.armed.pop(0) if self.armed else None
        if fault == "in_progress":
            raise _client_error("TransactionInProgressException")
        token = request.get("ClientRequestToken")
        if token is not None and self._tokens.get(token) == request["TransactItems"]:
            return {}
        response = self.client.transact_write_items(**request)
        if token is not None:
            self._tokens[token] = request["TransactItems"]
        if fault == "lost":
            raise ReadTimeoutError(endpoint_url=_ENDPOINT)
        if fault == "conflict":
            reasons = [{"Code": "ConditionalCheckFailed"}]
            raise _client_error("TransactionCanceledException", reasons)
        return response

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self.client, name)
        if name not in _WRITES:
            return attribute

        def recorded(**request: Any) -> Any:
            self.writes.append({"operation": name, **request})
            return attribute(**request)

        return recorded


class MotoFaults:
    """Arma faltas de transporte no cliente moto do adapter."""

    def __init__(self, client: FaultyClient) -> None:
        self._client = client

    def transaction_in_progress(self) -> None:
        """A próxima transação é recusada com TransactionInProgress."""
        self._client.armed.append("in_progress")

    def lose_response(self) -> None:
        """A próxima transação é aplicada e a resposta se perde."""
        self._client.armed.append("lost")

    def conflict_after_apply(self) -> None:
        """A próxima transação é aplicada e responde como conflito condicional."""
        self._client.armed.append("conflict")

    def preempt(self, competitor: Callable[[], object]) -> None:
        """O concorrente escreve entre a leitura e a próxima transação."""
        self._client.competitors.append(competitor)

    def hold_start_permit(self, command: ClaimRunDispatchStart) -> None:
        """Semeia o semáforo do ambiente detido pelo dispatch, fora do registro de escritas."""
        holder = PermitHolder(command.tenant_id, command.run_id, command.dispatch_id)
        permit = UnitPermit(
            environment=command.environment,
            token=command.claim.permit_token,
            holder=holder,
            execution_ref=None,
            acquired_at=command.now,
            lease_until=command.now + timedelta(seconds=command.lease_seconds),
            canary_promotion_id=None,
        )
        self._client.client.put_item(TableName=_TABLE_NAME, Item=semaphore_item(permit))

    @property
    def client(self) -> FaultyClient:
        """Returns: Cliente com as faltas pendentes e as escritas registradas."""
        return self._client


@contextmanager
def moto_subject() -> Iterator[MotoSubject]:
    """Yields: Adapter de produção sob moto, relógio e faltas armáveis."""
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        _create_table(client)
        faulty = FaultyClient(client)
        clock = MutableClock(_NOW)
        yield DynamoDBControlPlane(faulty, _TABLE_NAME, clock.now), clock, MotoFaults(faulty)
