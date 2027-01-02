"""Pedidos de acesso municipal no plano de controle DynamoDB."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from botocore.exceptions import BotoCoreError, ClientError

from cnes_domain.control_plane import (
    MANAGER_ROLE,
    MAX_PENDING_PER_USER,
    VIEWER_ROLE,
    AccessDecision,
    AccessRequest,
    AccessRequestError,
    AccessRequestErrorCode,
    AccessRequestStatus,
    Conflict,
    Membership,
)
from cnes_infra.control_plane import (
    Action,
    Item,
    absent_check_action,
    check_action,
    decode_model,
    encode_model,
    entity_key,
    execute_transaction,
    item_key,
    key_component,
    membership_key,
    payload,
    put_action,
    query_pages,
    tenant_partition,
    transaction_conflict,
)
from cnes_infra.control_plane_store.dynamodb_tenants import membership_item

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime
    from uuid import UUID

    from cnes_domain.control_plane import AccessVerdict, NewAccessRequest
    from cnes_domain.kernel import TenantId

_ENTITY = "ACCESSREQ"
_HISTORY = "ACCESSREQ_DECISION"


def _key(tenant_id: TenantId, user_id: str) -> tuple[str, str]:
    return entity_key(tenant_id, _ENTITY, user_id)


def _item(request: AccessRequest) -> Item:
    attributes = {
        "gsi1pk": f"USER#{key_component(request.user_id)}",
        "gsi1sk": f"{_ENTITY}#{key_component(request.tenant_id)}",
    }
    return encode_model(request, _ENTITY, _key(request.tenant_id, request.user_id), attributes)


def _history_item(request: AccessRequest) -> Item:
    key = entity_key(request.tenant_id, _HISTORY, request.request_id)
    return encode_model(request, _HISTORY, key)


def _unavailable() -> AccessRequestError:
    return AccessRequestError(AccessRequestErrorCode.UNAVAILABLE)


class DynamoDBAccessRequests:
    def __init__(
        self,
        client: Any,
        table_name: str,
        clock: Callable[[], datetime],
        uuid_factory: Callable[[], UUID],
    ) -> None:
        self._client = client
        self._table = table_name
        self._clock = clock
        self._uuid = uuid_factory

    def create(self, new: NewAccessRequest) -> AccessRequest:
        """Args: new: Município, identidade verificada e motivo do solicitante.
        Returns: Pedido pendente, no lugar de um já decidido.
        Raises: AccessRequestError: Pendente, teto da conta, membership ou indisponibilidade.
        """
        previous = self._open_slot(new)
        self._require_quota(new.user_id)
        request = AccessRequest(
            **new.model_dump(),
            request_id=self._uuid().hex,
            created_at=self._clock(),
            previous_decision=(
                None if previous is None else decode_model(previous, AccessRequest).decision
            ),
        )
        expected = None if previous is None else payload(previous)
        member_key = membership_key(new.tenant_id, new.user_id)
        actions = (
            put_action(self._table, _item(request), expected),
            absent_check_action(self._table, member_key),
        )
        if not self._commit(actions):
            self._open_slot(new)
            raise _unavailable()
        return request

    def list_by_user(self, user_id: str) -> tuple[AccessRequest, ...]:
        """Returns: Pedidos do usuário em todos os municípios, pelo índice eventual.
        Raises: AccessRequestError: Armazenamento indisponível.
        """
        query = {
            "IndexName": "gsi1",
            "KeyConditionExpression": "gsi1pk = :pk AND begins_with(gsi1sk, :prefix)",
        }
        items = self._query(query, f"USER#{key_component(user_id)}", _ENTITY)
        return tuple(decode_model(item, AccessRequest) for item in items)

    def list_by_tenant(self, tenant_id: TenantId) -> tuple[AccessRequest, ...]:
        """Returns: Último pedido de cada pessoa ao município, por leitura forte.
        Raises: AccessRequestError: Armazenamento indisponível.
        """
        items = self._tenant_items(tenant_id, _ENTITY)
        return tuple(decode_model(item, AccessRequest) for item in items)

    def list_decisions(self, tenant_id: TenantId) -> tuple[AccessRequest, ...]:
        """Returns: Todos os pedidos decididos do município, inclusive os já substituídos.
        Raises: AccessRequestError: Armazenamento indisponível.
        """
        items = self._tenant_items(tenant_id, _HISTORY)
        return tuple(decode_model(item, AccessRequest) for item in items)

    def require_pending(self, tenant_id: TenantId, request_id: str) -> None:
        """Args: tenant_id: Município do gestor; request_id: Pedido.
        Raises: AccessRequestError: Pedido desconhecido, já decidido ou indisponibilidade.
        """
        self._pending_item(tenant_id, request_id)

    def decide(self, tenant_id: TenantId, request_id: str, verdict: AccessVerdict) -> AccessRequest:
        """Args: tenant_id: Município do gestor; request_id: Pedido; verdict: Resultado.
        Returns: Pedido decidido; aprovar cria a membership viewer que ainda não exista.
        Raises: AccessRequestError: Sem papel de gestor, pedido desconhecido, decidido ou falha.
        """
        manager = self._manager_item(tenant_id, verdict.decided_by)
        item = self._pending_item(tenant_id, request_id)
        pending = decode_model(item, AccessRequest)
        decision = AccessDecision(**verdict.model_dump(), decided_at=self._clock())
        decided = pending.model_copy(update={"decision": decision})
        actions = [
            put_action(self._table, _item(decided), payload(item)),
            put_action(self._table, _history_item(decided), None),
            check_action(self._table, manager),
        ]
        own = pending.user_id == verdict.decided_by
        if decision.status is AccessRequestStatus.APPROVED and not own:
            actions.extend(self._grant(decided, decision))
        if not self._commit(tuple(actions)):
            self._manager_item(tenant_id, verdict.decided_by)
            self._pending_item(tenant_id, request_id)
            raise _unavailable()
        return decided

    def _manager_item(self, tenant_id: TenantId, user_id: str) -> Item:
        item = self._get(membership_key(tenant_id, user_id))
        if item is None or decode_model(item, Membership).role != MANAGER_ROLE:
            raise AccessRequestError(AccessRequestErrorCode.NOT_MANAGER)
        return item

    def _grant(self, request: AccessRequest, decision: AccessDecision) -> tuple[Action, ...]:
        existing = self._get(membership_key(request.tenant_id, request.user_id))
        if existing is not None:
            return (check_action(self._table, existing),)
        membership = Membership(
            tenant_id=request.tenant_id,
            user_id=request.user_id,
            role=VIEWER_ROLE,
            created_at=decision.decided_at,
            oidc_issuer=request.oidc_issuer,
        )
        return (put_action(self._table, membership_item(membership), None),)

    def _open_slot(self, new: NewAccessRequest) -> Item | None:
        if self._get(membership_key(new.tenant_id, new.user_id)) is not None:
            raise AccessRequestError(AccessRequestErrorCode.ALREADY_MEMBER)
        item = self._get(_key(new.tenant_id, new.user_id))
        if item is not None and decode_model(item, AccessRequest).decision is None:
            raise AccessRequestError(AccessRequestErrorCode.PENDING)
        return item

    def _require_quota(self, user_id: str) -> None:
        pending = sum(request.decision is None for request in self.list_by_user(user_id))
        if pending >= MAX_PENDING_PER_USER:
            raise AccessRequestError(AccessRequestErrorCode.LIMIT)

    def _pending_item(self, tenant_id: TenantId, request_id: str) -> Item:
        for item in self._tenant_items(tenant_id, _ENTITY):
            request = decode_model(item, AccessRequest)
            if request.request_id == request_id:
                if request.decision is not None:
                    raise AccessRequestError(AccessRequestErrorCode.DECIDED)
                return item
        if self._get(entity_key(tenant_id, _HISTORY, request_id)) is not None:
            raise AccessRequestError(AccessRequestErrorCode.DECIDED)
        raise AccessRequestError(AccessRequestErrorCode.UNKNOWN)

    def _get(self, key: tuple[str, str]) -> Item | None:
        try:
            response = self._client.get_item(
                TableName=self._table, Key=item_key(*key), ConsistentRead=True
            )
        except (BotoCoreError, ClientError) as error:
            raise _unavailable() from error
        return response.get("Item")

    def _tenant_items(self, tenant_id: TenantId, entity: str) -> tuple[Item, ...]:
        query = {
            "KeyConditionExpression": "pk = :pk AND begins_with(sk, :prefix)",
            "ConsistentRead": True,
        }
        return self._query(query, tenant_partition(tenant_id), entity)

    def _query(self, request: dict[str, Any], partition: str, entity: str) -> tuple[Item, ...]:
        query = request | {
            "TableName": self._table,
            "ExpressionAttributeValues": {":pk": {"S": partition}, ":prefix": {"S": f"{entity}#"}},
        }
        try:
            return tuple(item for page in query_pages(self._client, query) for item in page)
        except (BotoCoreError, ClientError) as error:
            raise _unavailable() from error

    def _commit(self, actions: tuple[Action, ...]) -> bool:
        try:
            execute_transaction(self._client, actions)
        except Conflict:
            return False
        except ClientError as error:
            if transaction_conflict(error):
                return False
            raise _unavailable() from error
        except BotoCoreError as error:
            raise _unavailable() from error
        return True
