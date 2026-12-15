"""Avaliação mínima de policies IAM: wildcards de ação e recurso, Deny explícito e condições."""

from collections.abc import Mapping, Sequence
from fnmatch import fnmatchcase
from typing import Any

type Statement = dict[str, Any]

EQUALS = {"StringEquals", "ArnEquals"}
LIKE = {"StringLike", "ArnLike"}


def _values(value: object) -> list[str]:
    return [str(item) for item in value] if isinstance(value, list) else [str(value)]


def _condition_holds(
    condition: Mapping[str, Mapping[str, object]], context: Mapping[str, str]
) -> bool:
    for operator, entries in condition.items():
        if operator not in EQUALS | LIKE:
            raise ValueError(f"condition_operator={operator}")
        for key, expected in entries.items():
            actual = context.get(key)
            if actual is None:
                return False
            patterns = _values(expected)
            matched = actual in patterns if operator in EQUALS else any(
                fnmatchcase(actual, pattern) for pattern in patterns
            )
            if not matched:
                return False
    return True


def _applies(
    statement: Statement, action: str, resource: str, context: Mapping[str, str]
) -> bool:
    actions = _values(statement["Action"])
    resources = _values(statement["Resource"])
    return (
        any(fnmatchcase(action.lower(), pattern.lower()) for pattern in actions)
        and any(fnmatchcase(resource, pattern) for pattern in resources)
        and _condition_holds(statement.get("Condition", {}), context)
    )


def allowed(
    statements: Sequence[Statement], action: str, resource: str,
    context: Mapping[str, str] | None = None,
) -> bool:
    """Args: Statements, ação, ARN do recurso e chaves de condição do pedido.
    Returns: True se algum Allow casa e nenhum Deny casa.
    """
    request = context or {}
    matching = [item for item in statements if _applies(item, action, resource, request)]
    return any(item["Effect"] == "Allow" for item in matching) and not any(
        item["Effect"] == "Deny" for item in matching
    )
