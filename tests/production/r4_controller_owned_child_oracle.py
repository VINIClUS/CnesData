"""Oráculo independente de alegações públicas sobre filho ainda pendente."""

from __future__ import annotations

from typing import Any

ORACLE_CASES = [
    "public-stopped",
    "public-reaped",
    "public-outcome",
    "public-event",
    "journal-stopped",
    "journal-reaped",
    "journal-outcome",
    "journal-event",
    "checkpoint-stopped",
    "checkpoint-reaped",
    "checkpoint-outcome",
    "checkpoint-event",
    "old-a",
    "pending",
    "timeout",
    "handle",
]


def _terminal_claim(row: dict[str, Any]) -> bool:
    flags = ("stopped", "terminal", "reaped", "collected", "group_empty")
    return (
        any(row.get(key) is True for key in flags)
        or row.get("returncode") is not None
        or row.get("reap_state") == "reaped"
        or row.get("kind") in {"nonzero", "terminal", "exit", "exited", "success", "completed"}
    )


def _identity(row: dict[str, Any], inherited: int | None) -> int | None:
    candidates = [
        row,
        row.get("process_record", {}),
        row.get("process_identity", {}),
        row.get("process", {}),
        row.get("snapshot", {}).get("process_record", {}),
    ]
    return next((item["pid"] for item in candidates if "pid" in item), inherited)


def _inspect(value: Any, pid: int | None, child_pid: int) -> None:
    if isinstance(value, list):
        for item in value:
            _inspect(item, pid, child_pid)
        return
    if not isinstance(value, dict):
        return
    current = _identity(value, pid)
    outcome = value.get("child_outcome")
    if isinstance(outcome, dict):
        assert not _terminal_claim(outcome), "pending_B_child_outcome"
    if current == child_pid:
        assert not _terminal_claim(value), "pending_B_terminal_claim"
    if value.get("kind") == "child_terminal":
        terminal_outcome = value.get("child_outcome", value.get("payload", {}).get("child_outcome"))
        assert isinstance(terminal_outcome, dict), "pending_B_terminal_event"
        assert terminal_outcome.get("kind") in {"timeout", "pending"}, "pending_B_terminal_event"
    for key, child in value.items():
        context = child_pid if key == "child_outcome" else current
        _inspect(child, context, child_pid)


def assert_pending_claims(child: Any, result: dict[str, Any], documents: list[Any]) -> None:
    assert not child.collected, "pending_B_collected"
    assert child.terminal is None, "pending_B_terminal"
    assert child.returncode is None, "pending_B_handle_returncode"
    _inspect(result, None, child.pid)
    _inspect(documents, None, child.pid)


def oracle_claim(case: str, old_pid: int, child_pid: int) -> tuple[dict[str, Any], list[Any]]:
    pid = old_pid if case == "old-a" else child_pid
    row: dict[str, Any] = {
        "process_record": {"pid": pid, "stopped": case == "old-a"},
        "process_stop": {
            "group_empty": case == "old-a",
            "reaped": False,
            "reap_state": "nonchild_or_absent",
        },
    }
    kind = case.rsplit("-", 1)[-1]
    if kind == "stopped":
        row["process_record"]["stopped"] = True
    if kind == "reaped":
        row["process_stop"]["reaped"] = True
    if kind == "outcome":
        row["child_outcome"] = {"kind": "nonzero", "returncode": 17}
    if kind == "event":
        row = {"kind": "child_terminal", "process_identity": {"pid": child_pid}}
    if case == "timeout":
        row["child_outcome"] = {"kind": "timeout", "returncode": None}
    if case.startswith("public-"):
        return {"status": "HELD", **row}, []
    if case.startswith("journal-"):
        return {"status": "HELD"}, [{"kind": "process_stopped", "snapshot": row}]
    if case.startswith("checkpoint-"):
        return {"status": "HELD"}, [{"snapshot": row}]
    return {"status": "HELD", **row}, [{"snapshot": row}]
