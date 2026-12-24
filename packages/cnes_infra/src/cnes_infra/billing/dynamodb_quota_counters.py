"""Contadores de capacidade do livro de cota: semente, pendente, contagem e leitura forte."""

import logging
from typing import Any

from cnes_domain.billing.models import CapacityKind
from cnes_domain.kernel import TenantId
from cnes_infra.billing._dynamodb_quota_items import (
    CAPACITY_COUNTERS,
    USAGE_ENTITY,
    settle_usage_update,
    usage_counter,
)
from cnes_infra.billing.dynamodb_items import get_item, put_new
from cnes_infra.billing.keys import capacity_usage_key, pending_capacity_key, tenant_account_key
from cnes_infra.control_plane.dynamodb_codec import (
    Action,
    Item,
    absent_check_action,
    check_action,
)
from cnes_infra.control_plane.dynamodb_keys import item_key

PENDING_CAPACITY_ENTITY = "BILLINGPENDINGCAPACITY"
CAPACITY_NOT_SEEDED = "capacity_not_seeded"
AGENT_COUNTER = CAPACITY_COUNTERS[CapacityKind.AGENT]
TENANT_COUNTER = CAPACITY_COUNTERS[CapacityKind.TENANT]
INITIAL_TENANTS = 1

logger = logging.getLogger(__name__)


def _number(value: int) -> dict[str, str]:
    return {"N": str(value)}


def capacity_seeded(item: Item | None) -> bool:
    """Returns: True se o item CAPACITY existe com os dois contadores semeados."""
    return item is not None and TENANT_COUNTER in item and AGENT_COUNTER in item


def log_not_seeded(billing_account_id: str, kind: str) -> None:
    """Registra a conta sem contador de capacidade semeado."""
    logger.warning(
        "capacity_counter_missing reason=%s billing_account_id=%s kind=%s",
        CAPACITY_NOT_SEEDED,
        billing_account_id,
        kind,
    )


def seed_capacity_actions(
    table: str, billing_account_id: str, tenant_id: TenantId, pending: Item | None
) -> tuple[Action, Action]:
    """Cria a semente CAPACITY da conta e o CAS do contador pendente do tenant inicial.

    Args: tabela, conta nova, tenant inicial e item pendente lido (ou None).
    Returns: Put da semente e Delete/ConditionCheck do pendente.
    """
    agents = usage_counter(pending, AGENT_COUNTER)
    seed = _seed_item(billing_account_id, INITIAL_TENANTS, agents)
    return put_new(table, seed), _pending_cas(table, tenant_id, pending, agents)


def empty_capacity_seed(table: str, billing_account_id: str) -> Action:
    """Cria a semente CAPACITY zerada da conta criada sem tenant inicial."""
    return put_new(table, _seed_item(billing_account_id, 0, 0))


def _seed_item(billing_account_id: str, tenants: int, agents: int) -> Item:
    pk, sk = capacity_usage_key(billing_account_id)
    return {
        "pk": {"S": pk},
        "sk": {"S": sk},
        "entity": {"S": USAGE_ENTITY},
        TENANT_COUNTER: _number(tenants),
        AGENT_COUNTER: _number(agents),
    }


def _pending_cas(table: str, tenant_id: TenantId, pending: Item | None, agents: int) -> Action:
    key = pending_capacity_key(tenant_id)
    if pending is None:
        return absent_check_action(table, key)
    return {
        "Delete": {
            "TableName": table,
            "Key": item_key(*key),
            "ConditionExpression": "#agents = :agents",
            "ExpressionAttributeNames": {"#agents": AGENT_COUNTER},
            "ExpressionAttributeValues": {":agents": _number(agents)},
        }
    }


def pending_transfer(table: str, tenant_id: TenantId, pending: Item | None) -> tuple[Action, int]:
    """Prepara a transferência do pendente do tenant que passa a ter conta.

    Args: tabela, tenant e item pendente lido (ou None).
    Returns: CAS do pendente e o número de agentes a somar na conta.
    """
    agents = usage_counter(pending, AGENT_COUNTER)
    return _pending_cas(table, tenant_id, pending, agents), agents


def linked_agent_actions(table: str, account: str, link: Item) -> tuple[Action, Action]:
    """Cria a contagem do agente novo na conta do link reverso lido.

    Args: tabela, conta decodificada e item do link reverso TENANT#t/BILLING_ACCOUNT.
    Returns: ConditionCheck do link inalterado e ADD agent_count no CAPACITY.
    """
    key = capacity_usage_key(account)
    return check_action(table, link), settle_usage_update(table, key, {AGENT_COUNTER: 1})


def count_update(table: str, account: str, agents: int, tenants: int) -> tuple[Action, ...]:
    """Returns: ADD dos contadores com delta no CAPACITY da conta; vazio sem delta."""
    deltas = {
        name: delta for name, delta in ((AGENT_COUNTER, agents), (TENANT_COUNTER, tenants)) if delta
    }
    if not deltas:
        return ()
    return (settle_usage_update(table, capacity_usage_key(account), deltas),)


def unlinked_agent_actions(table: str, tenant_id: TenantId) -> tuple[Action, Action]:
    """Cria a contagem do agente novo no contador pendente do tenant sem conta.

    Args: tabela e tenant sem link reverso.
    Returns: ConditionCheck da ausência do link e ADD agent_count no pendente.
    """
    update: Action = {
        "Update": {
            "TableName": table,
            "Key": item_key(*pending_capacity_key(tenant_id)),
            "UpdateExpression": "SET #entity = :entity ADD #agents :one",
            "ExpressionAttributeNames": {"#entity": "entity", "#agents": AGENT_COUNTER},
            "ExpressionAttributeValues": {
                ":entity": {"S": PENDING_CAPACITY_ENTITY},
                ":one": _number(1),
            },
        }
    }
    return absent_check_action(table, tenant_account_key(tenant_id)), update


class DynamoCapacityCounters:
    """Lê `BILLING#<conta>/CAPACITY`; contador ausente significa capacidade não semeada."""

    def __init__(self, client: Any, table_name: str) -> None:
        self._client = client
        self._table_name = table_name

    def get_capacity_count(self, billing_account_id: str, kind: CapacityKind) -> int | None:
        """Args: billing_account_id: Conta; kind: Agente ou tenant.
        Returns: Contador lido com consistência forte; None quando ausente.
        Raises: BillingDependencyError, PermanentBillingError.
        """
        key = capacity_usage_key(billing_account_id)
        item = get_item(self._client, self._table_name, key, True)
        attribute = CAPACITY_COUNTERS[kind]
        if item is None or attribute not in item:
            return None
        return usage_counter(item, attribute)
