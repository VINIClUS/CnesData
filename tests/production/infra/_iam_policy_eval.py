"""Avaliação mínima de policies IAM: wildcards de ação e recurso, Deny explícito e condições."""

from collections.abc import Mapping, Sequence
from fnmatch import fnmatchcase
from typing import Any

type Statement = dict[str, Any]
type Context = Mapping[str, str | Sequence[str]]

EQUALS = {"StringEquals", "ArnEquals"}
LIKE = {"StringLike", "ArnLike"}
FOR_ALL = "ForAllValues:"


def _values(value: object) -> list[str]:
    return [str(item) for item in value] if isinstance(value, list | tuple) else [str(value)]


def _matches(operator: str, actual: str, patterns: list[str]) -> bool:
    if operator in EQUALS:
        return actual in patterns
    return any(fnmatchcase(actual, pattern) for pattern in patterns)


def _entry_holds(operator: str, actual: object, patterns: list[str]) -> bool:
    if operator == "Null":
        return (actual is None) == (patterns == ["true"])
    base = operator.removeprefix(FOR_ALL)
    if base not in EQUALS | LIKE:
        raise ValueError(f"condition_operator={operator}")
    if actual is None:
        return operator.startswith(FOR_ALL)
    values = _values(actual)
    if operator.startswith(FOR_ALL):
        return all(_matches(base, value, patterns) for value in values)
    return len(values) == 1 and _matches(base, values[0], patterns)


def _condition_holds(condition: Mapping[str, Mapping[str, object]], context: Context) -> bool:
    return all(
        _entry_holds(operator, context.get(key), _values(expected))
        for operator, entries in condition.items()
        for key, expected in entries.items()
    )


def _applies(statement: Statement, action: str, resource: str, context: Context) -> bool:
    actions = _values(statement["Action"])
    resources = _values(statement["Resource"])
    return (
        any(fnmatchcase(action.lower(), pattern.lower()) for pattern in actions)
        and any(fnmatchcase(resource, pattern) for pattern in resources)
        and _condition_holds(statement.get("Condition", {}), context)
    )


def allowed(
    statements: Sequence[Statement],
    action: str,
    resource: str,
    context: Context | None = None,
) -> bool:
    """Args: Statements, ação, ARN do recurso e chaves de condição do pedido (listas em
    chaves multivaloradas como dynamodb:LeadingKeys).
    Returns: True se algum Allow casa e nenhum Deny casa.
    """
    request = context or {}
    matching = [item for item in statements if _applies(item, action, resource, request)]
    return any(item["Effect"] == "Allow" for item in matching) and not any(
        item["Effect"] == "Deny" for item in matching
    )
