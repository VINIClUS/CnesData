"""DynamoDB idempotency, publication, and outbox transactions."""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError
from pydantic import ValidationError

from cnes_domain.control_plane import (
    BeginIdempotency,
    Conflict,
    DatasetPointer,
    DatasetVersion,
    IdempotencyOutcome,
    IdempotencyRecord,
    NotFound,
    OutboxCursor,
    OutboxEvent,
    OutboxPage,
    PublishDataset,
    Run,
    RunState,
    next_outbox_cursor,
    transition_run,
)
from cnes_domain.control_plane import ControlPlaneErrorCode as ErrorCode
from cnes_infra.control_plane import (
    Action,
    Item,
    check_action,
    decode_model,
    encode_model,
    idempotency_key,
    item_key,
    key_component,
    outbox_key,
    payload,
    pointer_key,
    put_action,
    run_entity_key,
    timestamp,
    version_key,
)
from cnes_infra.control_plane_store._publication_order import is_superseded
from cnes_infra.control_plane_store.dynamodb_host import DynamoDBHost
from cnes_infra.control_plane_store.dynamodb_outbox_cursor import DynamoOutboxCursor

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.kernel import TenantId

logger = logging.getLogger(__name__)


class _NonCanonicalEventError(Exception):
    pass


class DynamoDBPublication(DynamoDBHost):
    """Implementa idempotência, publicação atômica e entrega de outbox."""

    def _idempotency_item(self, record: IdempotencyRecord) -> Item:
        key = idempotency_key(record.tenant_id, record.scope, record.key)
        item = encode_model(record, "IDEMPOTENCYRECORD", key)
        item["expires_at"] = {"N": str(int(record.expires_at.timestamp()))}
        return item

    def _version_item(self, version: DatasetVersion) -> Item:
        key = version_key(version.tenant_id, version.dataset_name, version.version_id)
        return encode_model(version, "DATASETVERSION", key)

    def _pointer_item(self, pointer: DatasetPointer) -> Item:
        key = pointer_key(pointer.tenant_id, pointer.dataset_name, pointer.pointer_name)
        return encode_model(pointer, "DATASETPOINTER", key)

    def _outbox_item(self, event: OutboxEvent) -> Item:
        attributes = {}
        if event.delivered_at is None:
            attributes = {
                "gsi6pk": "OUTBOX#PENDING",
                "gsi6sk": f"{timestamp(event.created_at)}#{key_component(event.event_id)}",
            }
        return encode_model(event, "OUTBOXEVENT", outbox_key(event.event_id), attributes)

    def _event_action(self, tenant_id: TenantId, event: OutboxEvent) -> Action:
        if event.delivered_at is not None:
            raise Conflict(ErrorCode.EVENT_DELIVERY_CONFLICT)
        if event.tenant_id != tenant_id:
            raise Conflict(ErrorCode.EVENT_TENANT_CONFLICT)
        existing = self._get_outbox_event(event.event_id)
        if existing is not None:
            raise Conflict(ErrorCode.EVENT_ID_CONFLICT)
        return put_action(self._table_name, self._outbox_item(event), None)

    def begin_idempotency(self, command: BeginIdempotency) -> IdempotencyOutcome:
        """Inicia ou reproduz uma operação idempotente."""
        key = idempotency_key(command.tenant_id, command.scope, command.key)
        item = self._get_item(key)
        outcome = self._existing_idempotency(item, command)
        if outcome is not None:
            return outcome
        record = IdempotencyRecord(
            tenant_id=command.tenant_id,
            scope=command.scope,
            key=command.key,
            request_hash=command.request_hash,
            status="STARTED",
            resource_id=command.resource_id,
            created_at=command.now,
            expires_at=command.expires_at,
        )
        expected = payload(item) if item is not None else None
        try:
            self._transact(
                (put_action(self._table_name, self._idempotency_item(record), expected),)
            )
        except Conflict:
            current = self._get_item(key)
            replay = self._existing_idempotency(current, command)
            if replay is not None:
                return replay
            raise
        return IdempotencyOutcome(record=record, created=True)

    @staticmethod
    def _existing_idempotency(
        item: Item | None, command: BeginIdempotency
    ) -> IdempotencyOutcome | None:
        if item is None:
            return None
        record = decode_model(item, IdempotencyRecord)
        if record.expires_at <= command.now:
            return None
        if record.request_hash != command.request_hash:
            raise Conflict(ErrorCode.IDEMPOTENCY_HASH_CONFLICT)
        return IdempotencyOutcome(record=record, created=False)

    def publish_dataset(self, command: PublishDataset) -> DatasetPointer:
        """Publica versão, run e evento; o ponteiro só avança se a run for a mais nova.

        Returns: Ponteiro vigente após a publicação; o de outra versão se a run foi superada.
        Raises: NotFound, Conflict, erros de billing ou do SDK.
        """
        run_key = run_entity_key(command.version.tenant_id, command.version.run_id)
        run_item = self._get_item(run_key)
        if run_item is None:
            raise NotFound(ErrorCode.RUN_MISSING)
        run = decode_model(run_item, Run)
        self._validate_publication_run(command, run)
        replay = self._publication_replay(command, run)
        if replay is not None:
            return replay
        if run.state is not RunState.PUBLISHING:
            raise Conflict(ErrorCode.RUN_NOT_PUBLISHING)
        billing = self._publication_billing_actions(command)
        pointer, pointer_action = self._publication_pointer(command, run)
        updated_run = transition_run(run, command.final_state).model_copy(
            update={"missing_sources": command.missing_sources}
        )
        actions = (
            put_action(self._table_name, self._version_item(command.version), None),
            pointer_action,
            put_action(self._table_name, self._run_item(updated_run), payload(run_item)),
            self._event_action(command.version.tenant_id, command.event),
            *billing,
        )
        try:
            self._transact(actions)
        except Conflict:
            winner_item = self._get_item(run_key)
            if winner_item is None:
                raise
            winner = self._publication_replay(command, decode_model(winner_item, Run))
            if winner is None:
                self._publication_guards(command)
                raise
            return winner
        self._log_superseded(command, pointer)
        return pointer

    def _publication_pointer(
        self, command: PublishDataset, run: Run
    ) -> tuple[DatasetPointer, Action]:
        version = command.version
        item = self._get_item(
            pointer_key(version.tenant_id, version.dataset_name, command.pointer_name)
        )
        current = decode_model(item, DatasetPointer) if item is not None else None
        current_version = current.version_id if current is not None else None
        if current_version != command.expected_version_id:
            raise Conflict(ErrorCode.POINTER_VERSION_CONFLICT)
        if item is not None and current is not None and self._superseded_by(run, current):
            return current, check_action(self._table_name, item)
        pointer = DatasetPointer(
            tenant_id=version.tenant_id,
            dataset_name=version.dataset_name,
            pointer_name=command.pointer_name,
            version_id=version.version_id,
            updated_at=self._clock(),
        )
        expected = payload(item) if item is not None else None
        return pointer, put_action(self._table_name, self._pointer_item(pointer), expected)

    def _superseded_by(self, run: Run, pointer: DatasetPointer) -> bool:
        active = self.get_dataset_version(
            pointer.tenant_id, pointer.dataset_name, pointer.version_id
        )
        if active is None:
            logger.warning(
                "dataset_pointer_version_missing tenant_id=%s dataset_name=%s run_id=%s"
                " pointer_version_id=%s",
                run.tenant_id,
                run.dataset_name,
                run.run_id,
                pointer.version_id,
            )
            return False
        return is_superseded(run, active, self.get_run(active.tenant_id, active.run_id))

    @staticmethod
    def _log_superseded(command: PublishDataset, pointer: DatasetPointer) -> None:
        version = command.version
        if pointer.version_id == version.version_id:
            return
        logger.info(
            "dataset_publication_superseded tenant_id=%s dataset_name=%s run_id=%s"
            " pointer_version_id=%s",
            version.tenant_id,
            version.dataset_name,
            version.run_id,
            pointer.version_id,
        )

    @staticmethod
    def _validate_publication_run(command: PublishDataset, run: Run) -> None:
        expected_key = (
            f"reconciliation/{run.tenant_id}/{run.competencia}/{run.run_id}/run-manifest.json"
        )
        if (command.version.dataset_name, command.version.run_manifest_key) != (
            run.dataset_name,
            expected_key,
        ):
            raise Conflict(ErrorCode.PUBLICATION_RUN_CONFLICT)

    def _publication_replay(self, command: PublishDataset, run: Run) -> DatasetPointer | None:
        terminal = {RunState.PUBLISHED, RunState.PUBLISHED_DEGRADED}
        if run.state not in terminal:
            return None
        version = self.get_dataset_version(
            command.version.tenant_id,
            command.version.dataset_name,
            command.version.version_id,
        )
        key = pointer_key(
            command.version.tenant_id, command.version.dataset_name, command.pointer_name
        )
        pointer = self._get_model(key, DatasetPointer)
        event = self._get_outbox_event(command.event.event_id)
        exact = (
            run.state is command.final_state
            and run.missing_sources == command.missing_sources
            and version == command.version
            and pointer is not None
            and self._event_replay_matches(event, command.event)
        )
        if not exact:
            raise Conflict(ErrorCode.PUBLICATION_REPLAY_CONFLICT)
        return pointer

    def get_dataset_pointer(self, tenant_id: TenantId, dataset_name: str) -> DatasetPointer | None:
        """Retorna o ponteiro current do dataset."""
        key = pointer_key(tenant_id, dataset_name, "current")
        return self._get_model(key, DatasetPointer)

    def get_dataset_version(
        self, tenant_id: TenantId, dataset_name: str, version_id: str
    ) -> DatasetVersion | None:
        """Retorna uma versão publicada do dataset."""
        key = version_key(tenant_id, dataset_name, version_id)
        return self._get_model(key, DatasetVersion)

    def _get_outbox_event(self, event_id: str) -> OutboxEvent | None:
        return self._get_model(outbox_key(event_id), OutboxEvent)

    @staticmethod
    def _event_replay_matches(current: OutboxEvent | None, event: OutboxEvent) -> bool:
        if current is None or event.delivered_at is not None:
            return False
        return current.model_copy(update={"delivered_at": None}) == event

    def _require_event_replay(self, tenant_id: TenantId, event: OutboxEvent) -> None:
        current = self._get_outbox_event(event.event_id)
        if event.tenant_id != tenant_id or not self._event_replay_matches(current, event):
            raise Conflict(ErrorCode.EVENT_ID_CONFLICT)

    def get_outbox_event(self, event_id: str) -> OutboxEvent | None:
        """Args: event_id da identidade global.
        Returns: Evento canônico ou None para item ausente ou incompatível.
        Raises: Erros do SDK ou de decodificação.
        """
        item = self._get_item(outbox_key(event_id))
        if item is None or item.get("entity") != {"S": "OUTBOXEVENT"}:
            return None
        event = decode_model(item, OutboxEvent)
        canonical = self._outbox_item(event)
        fields = (
            ("pk", "sk")
            if event.delivered_at is not None
            else (
                "pk",
                "sk",
                "gsi6pk",
                "gsi6sk",
            )
        )
        return event if all(item.get(name) == canonical[name] for name in fields) else None

    def _pending_outbox_event(self, candidate: Item, key: tuple[str, str]) -> OutboxEvent | None:
        item = self._get_item(key)
        if item is None or item.get("entity", {}).get("S") != "OUTBOXEVENT":
            return None
        current_index = (item.get("gsi6pk"), item.get("gsi6sk"))
        candidate_index = (candidate.get("gsi6pk"), candidate.get("gsi6sk"))
        if current_index != candidate_index:
            return None
        event = decode_model(item, OutboxEvent)
        if event.delivered_at is not None:
            return None
        canonical = self._outbox_item(event)
        if any(item.get(name) != canonical[name] for name in ("pk", "sk", "gsi6pk", "gsi6sk")):
            raise _NonCanonicalEventError
        return event

    def read_outbox_page(self, cursor: OutboxCursor | None, limit: int) -> OutboxPage:
        """Args: Cursor opcional e limite da página bruta.
        Returns: Eventos revalidados, tokens e total de pendentes ilegíveis.
        Raises: ValueError ou erros do SDK.
        """
        if limit < 1:
            raise ValueError("limit=invalid")
        durable = DynamoOutboxCursor(self._client, self._table_name)
        expected = durable.load() if cursor is None else cursor
        request: dict[str, Any] = {
            "TableName": self._table_name,
            "IndexName": "gsi6",
            "KeyConditionExpression": "gsi6pk = :partition",
            "ExpressionAttributeValues": {":partition": {"S": "OUTBOX#PENDING"}},
            "ScanIndexForward": True,
            "Limit": limit,
        }
        if expected is not None and expected.position is not None:
            request["ExclusiveStartKey"] = json.loads(expected.position)
        response = self._client.query(**request)
        events: dict[str, OutboxEvent] = {}
        unreadable = 0
        for candidate in response.get("Items", ()):
            key = (
                candidate.get("base_pk", candidate["pk"])["S"],
                candidate.get("base_sk", candidate["sk"])["S"],
            )
            try:
                event = self._pending_outbox_event(candidate, key)
            except (KeyError, ValidationError, _NonCanonicalEventError):
                logger.warning("outbox_event_unreadable pk=%s sk=%s", *key)
                unreadable += 1
                continue
            if event is not None:
                events[event.event_id] = event
        last_key = response.get("LastEvaluatedKey")
        position = json.dumps(last_key, sort_keys=True) if last_key else None
        following = next_outbox_cursor(expected, position)
        return OutboxPage(tuple(events.values()), expected, following, unreadable)

    def advance_outbox_cursor(
        self,
        expected: OutboxCursor | None,
        next_cursor: OutboxCursor | None,
    ) -> bool:
        """Args: Token esperado e próxima geração ou volta ao início.
        Returns: True para avanço; False para perda do CAS.
        Raises: ValueError ou erros do SDK.
        """
        return DynamoOutboxCursor(self._client, self._table_name).advance(expected, next_cursor)

    def mark_outbox_delivered(self, event_id: str, delivered_at: datetime) -> None:
        """Args: Identidade global e instante de entrega.
        Returns: None após marcador condicional ou replay idêntico.
        Raises: NotFound, Conflict ou erros do SDK.
        """
        item = self._get_item(outbox_key(event_id))
        if item is None:
            raise NotFound(ErrorCode.OUTBOX_EVENT_MISSING)
        event = decode_model(item, OutboxEvent)
        if event.delivered_at is not None:
            if event.delivered_at != delivered_at:
                raise Conflict(ErrorCode.OUTBOX_DELIVERY_CONFLICT)
            return
        updated = event.model_copy(update={"delivered_at": delivered_at})
        encoded = self._outbox_item(updated)
        try:
            self._client.update_item(
                TableName=self._table_name,
                Key=item_key(*outbox_key(event_id)),
                UpdateExpression="SET payload = :next REMOVE gsi6pk, gsi6sk",
                ConditionExpression="#entity = :entity AND payload = :expected",
                ExpressionAttributeNames={"#entity": "entity"},
                ExpressionAttributeValues={
                    ":entity": {"S": "OUTBOXEVENT"},
                    ":expected": item["payload"],
                    ":next": encoded["payload"],
                },
            )
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise
            current = self.get_outbox_event(event_id)
            if current != updated:
                raise Conflict(ErrorCode.OUTBOX_DELIVERY_CONFLICT) from error
