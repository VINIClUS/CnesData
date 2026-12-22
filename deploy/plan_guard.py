"""Guarda do plano OpenTofu sobre `tofu show -json`, antes da aprovação humana."""

from __future__ import annotations

import json
import os
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPLACEABLE = frozenset({"aws_ecs_task_definition"})
IAM_PREFIX = "aws_iam_"
_SIMPLE: dict[tuple[str, ...], str] = {
    (action,): action for action in ("no-op", "read", "create", "update", "delete")
}


class PlanError(ValueError):
    pass


@dataclass(frozen=True)
class Review:
    counts: dict[str, int]
    changes: tuple[tuple[str, str], ...]
    refused: tuple[tuple[str, str], ...]


def classify(actions: list[str]) -> str | None:
    """Returns:
    no-op, read, create, update, delete ou replace; None para ação desconhecida.
    """
    if sorted(actions) == ["create", "delete"]:
        return "replace"
    return _SIMPLE.get(tuple(actions))


def refusal(kind: str, action: str | None, allow_iam: bool) -> str | None:
    """Returns:
    Motivo da recusa, ou None quando a mudança passa pela regra do contrato.
    """
    if action is None:
        return "action"
    if action == "delete":
        return "delete"
    if action == "replace" and kind not in REPLACEABLE:
        return "replace"
    if action == "create" and kind.startswith(IAM_PREFIX) and not allow_iam:
        return "iam"
    return None


def review(plan: Any, *, allow_iam: bool) -> Review:
    """Raises:
    PlanError: documento que não é plano JSON do tofu ou plano com erro.
    """
    if not isinstance(plan, dict) or not isinstance(plan.get("format_version"), str):
        raise PlanError("plan=format")
    if plan.get("errored") is not False and "errored" in plan:
        raise PlanError("plan=errored")
    counts: Counter[str] = Counter()
    changes: list[tuple[str, str]] = []
    refused: list[tuple[str, str]] = []
    for item in plan.get("resource_changes", []):
        action = classify(list(item["change"]["actions"]))
        counts[action or "unknown"] += 1
        if action not in {"no-op", "read"}:
            changes.append((action or "unknown", item["address"]))
        reason = refusal(item["type"], action, allow_iam)
        if reason is not None:
            refused.append((item["address"], reason))
    return Review(dict(counts), tuple(changes), tuple(refused))


def main(argv: list[str] | None = None) -> int:
    """Returns:
    0 quando o plano passa na guarda; 1 quando alguma mudança é recusada.
    """
    arguments = sys.argv[1:] if argv is None else argv
    plan = json.loads(Path(arguments[0]).read_text(encoding="utf-8"))
    result = review(plan, allow_iam=os.environ.get("ALLOW_IAM_CHANGES") == "true")
    lines = [f"plan_change action={action} address={address}" for action, address in result.changes]
    lines += [
        f"plan_guard=refused address={address} reason={reason}"
        for address, reason in result.refused
    ]
    if not result.refused:
        totals = " ".join(f"{name}={count}" for name, count in sorted(result.counts.items()))
        lines.append(f"plan_guard=accepted {totals}".rstrip())
    sys.stdout.write("\n".join(lines) + "\n")
    return 1 if result.refused else 0


if __name__ == "__main__":
    sys.exit(main())
