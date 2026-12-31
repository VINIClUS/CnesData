"""Updates condicionais do gate: expressões, liberação do permit e devolução da tentativa."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.environment_gate import REFUSED_START_STATE
from cnes_infra.control_plane import timestamp

if TYPE_CHECKING:
    from cnes_domain.environment_gate import ReleaseUnitPermit

HOLDER_DISPATCH: Final = "holder_dispatch_id"
# Highest permit token refunded in the month: tokens only grow, so one number covers them all.
REFUNDED: Final = "refunded_token"
HELD_CONDITION: Final = "#token = :token AND attribute_exists(#holder_dispatch)"
UNBOUND_CONDITION: Final = "attribute_not_exists(#execution_ref)"
_NAMES: Final = {
    "#entity": "entity",
    "#token": "token",
    "#updated": "updated_at",
    "#holder_tenant": "holder_tenant_id",
    "#holder_run": "holder_run_id",
    "#holder_dispatch": HOLDER_DISPATCH,
    "#acquired": "acquired_at",
    "#lease": "lease_until",
    "#execution_ref": "execution_ref",
    "#canary": "canary_promotion_id",
    "#state": "state",
    "#promotion": "promotion_id",
    "#version": "version",
    "#changed": "changed_at",
    "#generation": "generation",
    "#request": "request_sha256",
    "#start": "start_state",
    "#fence_version": "fence_version",
    "#settlement": "settlement",
    "#confirmed": "confirmed_at",
    "#period": "attempt_period",
}


@dataclass(frozen=True, slots=True)
class GateUpdate:
    """UpdateItem condicional de um item do gate, com os nomes usados nas expressões."""

    expression: str
    condition: str
    values: dict[str, dict[str, str]]

    def request(self) -> dict[str, Any]:
        return {
            "UpdateExpression": self.expression,
            "ConditionExpression": self.condition,
            "ExpressionAttributeNames": gate_names(self.expression, self.condition),
            "ExpressionAttributeValues": self.values,
        }


def gate_names(*expressions: str) -> dict[str, str]:
    used = " ".join(expressions)
    return {placeholder: name for placeholder, name in _NAMES.items() if placeholder in used}


def text_value(value: str) -> dict[str, str]:
    return {"S": value}


def number_value(value: int) -> dict[str, str]:
    return {"N": str(value)}


def release_update(command: ReleaseUnitPermit) -> GateUpdate:
    """Returns: Remoção do detentor sob as guardas de `release_permit`."""
    holder = "#holder_tenant, #holder_run, #holder_dispatch, #acquired, #lease"
    condition = HELD_CONDITION
    values = {":token": number_value(command.token), ":now": text_value(timestamp(command.now))}
    if command.anchor is not None:
        condition += f" AND #acquired = :anchor AND {UNBOUND_CONDITION}"
        values[":anchor"] = text_value(timestamp(command.anchor))
    if command.proof is None:
        condition += " AND (attribute_not_exists(#generation) OR #start = :reserved)"
        values[":reserved"] = text_value("RESERVED")
    if command.resolution == "CANCEL_BEFORE_SEND":
        condition += f" AND #start = :reserved AND {UNBOUND_CONDITION}"
        values[":reserved"] = text_value("RESERVED")
    sets = "#updated = :now"
    if command.generation is not None:
        condition += " AND #generation = :generation"
        values[":generation"] = number_value(command.generation)
    if command.proof is not None:
        sets += ", #settlement = :settlement"
        values[":settlement"] = text_value(command.proof.decode())
    if command.refund is not None:
        condition += (
            f" AND #start = :refused AND #period = :period AND #holder_dispatch = :dispatch"
            f" AND {UNBOUND_CONDITION}"
        )
        values[":refused"] = text_value(REFUSED_START_STATE)
        values[":period"] = text_value(command.refund.period)
        values[":dispatch"] = text_value(command.refund.dispatch_id)
    holder += ", #generation, #request, #start, #fence_version, #period"
    return GateUpdate(
        f"REMOVE {holder}, #execution_ref, #canary SET {sets}",
        condition,
        values,
    )


def refund_request(dispatch_id: str, token: int) -> dict[str, Any]:
    """Returns: Update que desconta o dispatch do mês, só se ele ainda estiver contado."""
    return {
        # The token outlives the entry: a late consume of the same permit must not count again.
        "UpdateExpression": "SET #refunded = :token ADD #count :minus_one DELETE #ids :idset",
        "ConditionExpression": "contains(#ids, :id) AND #count > :zero",
        "ExpressionAttributeNames": {
            "#refunded": REFUNDED,
            "#count": "attempts",
            "#ids": "dispatch_ids",
        },
        "ExpressionAttributeValues": {
            ":token": number_value(token),
            ":minus_one": number_value(-1),
            ":zero": number_value(0),
            ":id": text_value(dispatch_id),
            ":idset": {"SS": [dispatch_id]},
        },
    }
