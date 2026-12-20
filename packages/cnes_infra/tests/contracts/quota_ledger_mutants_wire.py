"""Edições de TransactItems que expressam os mutantes do livro de cota no wire DynamoDB."""

from __future__ import annotations

import copy
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest

    from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

    type Action = dict[str, Any]
    type Edit = Callable[[list[Action]], list[Action]]
    type Apply = Callable[[QuotaSubject, pytest.MonkeyPatch], None]

_TRANSACTION: Final = "transact_write_items"
_ABSENT: Final = "attribute_not_exists(pk)"


def label(action: Action) -> str:
    """Returns: `Tipo:ENTIDADE` do Put, ou `Tipo:<prefixo do sk>` das demais ações."""
    kind, body = next(iter(action.items()))
    if "Item" in body:
        return f"{kind}:{body['Item']['entity']['S']}"
    return f"{kind}:{body['Key']['sk']['S'].split('#')[0]}"


def on_transaction(when: frozenset[str], unless: frozenset[str], edit: Edit) -> Apply:
    """Returns: Mutante que edita só transações com todos os rótulos de `when` e nenhum de
    `unless`."""

    def mutate(name: str, request: dict[str, Any]) -> dict[str, Any]:
        if name != _TRANSACTION:
            return request
        items = request["TransactItems"]
        labels = {label(action) for action in items}
        if not when <= labels or labels & unless:
            return request
        return {**request, "TransactItems": edit(copy.deepcopy(items))}

    def apply(subject: QuotaSubject, _patch: pytest.MonkeyPatch) -> None:
        subject.wire.mutation = replace(subject.wire.mutation, request=mutate)

    return apply


def _body(action: Action) -> dict[str, Any]:
    return next(iter(action.values()))


def _each(target: str, change: Callable[[dict[str, Any]], None]) -> Edit:
    def edit(items: list[Action]) -> list[Action]:
        for action in items:
            if label(action) == target:
                change(_body(action))
        return items

    return edit


def drop(*targets: str) -> Edit:
    """Returns: Edição que remove as ações com os rótulos dados."""
    return lambda items: [action for action in items if label(action) not in targets]


def fail_check(target: str, sk_prefix: str = "") -> Edit:
    """Returns: Edição que troca a condição do ConditionCheck (do sk com o prefixo) por
    ausência do item."""

    def change(body: dict[str, Any]) -> None:
        if not body["Key"]["sk"]["S"].startswith(sk_prefix):
            return
        body["ConditionExpression"] = _ABSENT
        body.pop("ExpressionAttributeNames", None)
        body.pop("ExpressionAttributeValues", None)

    return _each(target, change)


def without_clause(clause: str, value: str | None) -> Edit:
    """Returns: Edição que tira uma cláusula AND do ConditionCheck do snapshot ou, sem valor,
    torna opcional o contador de capacidade semeado."""

    def snapshot(body: dict[str, Any]) -> None:
        parts = body["ConditionExpression"].split(" AND ")
        body["ConditionExpression"] = " AND ".join(part for part in parts if part != clause)
        body["ExpressionAttributeValues"].pop(value, None)

    def capacity(body: dict[str, Any]) -> None:
        optional = "attribute_not_exists(#guard) OR"
        body["ConditionExpression"] = body["ConditionExpression"].replace(clause + " AND", optional)

    if value is None:
        return _each("Update:CAPACITY", capacity)
    return _each("ConditionCheck:ENTITLEMENT", snapshot)


def _delta_value(body: dict[str, Any], attribute: str) -> str | None:
    names = body["ExpressionAttributeNames"]
    alias = next(
        (key for key, name in names.items() if key.startswith("#a") and name == attribute), None
    )
    return None if alias is None else ":" + alias[1:]


def zero_delta(target: str, attribute: str) -> Edit:
    """Returns: Edição que zera o ADD do atributo no Update com o rótulo dado."""

    def change(body: dict[str, Any]) -> None:
        value = _delta_value(body, attribute)
        if value is not None:
            body["ExpressionAttributeValues"][value] = {"N": "0"}

    return _each(target, change)


def raise_ceiling(attribute: str) -> Edit:
    """Returns: Edição que soma o próprio delta ao teto do contador guardado (off-by-one)."""

    def edit(items: list[Action]) -> list[Action]:
        for action in items:
            body = _body(action)
            names = body.get("ExpressionAttributeNames", {})
            value = _delta_value(body, attribute) if "Update" in action else None
            if names.get("#guard") != attribute or value is None:
                continue
            values = body["ExpressionAttributeValues"]
            ceiling = int(values[":ceiling"]["N"]) + int(values[value]["N"])
            values[":ceiling"] = {"N": str(ceiling)}
        return items

    return edit


def rename_reason(reason: str) -> Edit:
    """Returns: Edição que troca o reason_code do evento do outbox por um genérico."""
    old, new = f'"reason_code":"{reason}"', '"reason_code":"expired"'

    def change(body: dict[str, Any]) -> None:
        text = body["Item"]["payload"]["S"]
        body["Item"]["payload"]["S"] = text.replace(old, new)

    return _each("Put:OUTBOXEVENT", change)


def set_counter(target: str, attribute: str, value: int) -> Edit:
    """Returns: Edição que grava outro valor no contador do Put com o rótulo dado."""

    def change(body: dict[str, Any]) -> None:
        body["Item"][attribute] = {"N": str(value)}

    return _each(target, change)
