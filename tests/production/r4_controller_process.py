"""Identidade Linux, parada de grupo e worker bloqueado da supervisão R4."""

from __future__ import annotations

import io
import json
import os
import select
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from r4_controller_journal import DurableLog
from r4_controller_state import (
    Authority,
    Budget,
    RecoveryState,
    approved_recipe,
    boot_id,
    mapping,
    path_identity,
    read_owned,
    require,
)


def _stat(pid: int) -> dict[str, Any] | None:
    try:
        raw = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError:
        return None
    fields = raw.rsplit(")", 1)[-1].split()
    require(len(fields) > 19 and raw.split("(", 1)[0].strip() == str(pid), "proc_stat")
    return {
        "pid": pid,
        "parent": int(fields[1]),
        "pgid": int(fields[2]),
        "session": int(fields[3]),
        "start_ticks": fields[19],
        "state": fields[0],
    }


def identity(pid: int) -> dict[str, Any]:
    """Returns: identidade exata observada de PID, grupo, boot e início."""
    row = _stat(pid)
    require(row is not None, "process_absent")
    assert row is not None
    require(os.getpgid(pid) == row["pgid"], "process_group_race")
    return {
        "pid": pid,
        "pgid": row["pgid"],
        "start_ticks": row["start_ticks"],
        "boot_id": boot_id(),
    }


def inventory(record: dict[str, Any]) -> list[dict[str, Any]]:
    """Returns: todos os membros observados do grupo e descendentes conhecidos."""
    require(record.get("boot_id") == boot_id(), "process_boot")
    rows = []
    for path in Path("/proc").iterdir():
        if path.name.isdecimal():
            row = _stat(int(path.name))
            if row is not None:
                rows.append(row)
    members = [row for row in rows if row["pgid"] == record["pgid"]]
    related = {record["pid"]}
    for _ in range(len(rows) + 1):
        added = {row["pid"] for row in rows if row["parent"] in related}
        if added <= related:
            break
        related |= added
    require(
        all(row["pgid"] == record["pgid"] for row in rows if row["pid"] in related), "escaped_child"
    )
    require(all(row["session"] == record["pgid"] for row in members), "foreign_group_member")
    return members


def _verify(record: dict[str, Any]) -> list[dict[str, Any]]:
    require(record.get("pid") == record.get("pgid"), "process_group")
    members = inventory(record)
    leader = next((row for row in members if row["pid"] == record["pid"]), None)
    if leader is not None:
        current = identity(record["pid"])
        require(
            current == {key: record[key] for key in current},
            "process_identity",
        )
    else:
        require(_stat(record["pid"]) is None, "leader_escaped")
        require(not any(row["state"] != "Z" for row in members), "leader_missing_live_group")
    return members


def _reap(pid: int) -> dict[str, Any]:
    try:
        observed, status = os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        return {"reaped": False, "reap_state": "nonchild_or_absent"}
    return {
        "reaped": observed == pid,
        "reap_state": "reaped" if observed == pid else "pending",
        "wait_status": status,
    }


def stop(state: RecoveryState, log: DurableLog) -> dict[str, Any]:
    """Returns: prova de ausência ou parada atribuída antes de mutações Docker."""
    record = state.facts.get("process_record", state.authority.raw["process"])
    members = _verify(record)
    _bound_members(state, record, members)
    if any(row["state"] != "Z" for row in members):
        require(record.get("stopped") is not True, "claimed_stopped_live")
        log.append("process_stop_intent", {"process": record, "members": members})
        _signal_until_empty(state, record)
    remaining = _verify(record)
    require(not any(row["state"] != "Z" for row in remaining), "group_live")
    result = {"group_empty": True, "members": remaining, **_reap(record["pid"])}
    state.facts["process_record"] = {**record, "stopped": True}
    state.facts["process_stop"] = result
    log.append("process_stopped", result)
    return result


def _signal_until_empty(state: RecoveryState, record: dict[str, Any]) -> None:
    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGKILL):
        members = _verify(record)
        _bound_members(state, record, members)
        if not any(row["state"] != "Z" for row in members):
            return
        state.budget.timeout()
        os.killpg(record["pgid"], signum)
        deadline = time.monotonic() + min(0.2, state.budget.timeout())
        while time.monotonic() < deadline:
            current = _verify(record)
            _bound_members(state, record, current)
            if not any(row["state"] != "Z" for row in current):
                return
            time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
    require(not any(row["state"] != "Z" for row in _verify(record)), "group_stop_failed")


def _ready(child: Any, remaining: float) -> None:
    require(child.stdout is not None, "worker_stdout")
    try:
        fd = child.stdout.fileno()
    except io.UnsupportedOperation:
        require(child.stdout.readline(7) == b"READY\n", "worker_ready")
        return
    require(select.select([fd], [], [], min(1.0, remaining))[0], "worker_ready_timeout")
    require(child.stdout.readline(7) == b"READY\n", "worker_ready")


def supervise(state: RecoveryState, log: DurableLog) -> dict[str, Any]:
    """Returns: resultado do filho inerte dentro do saldo ativo original."""
    recipe = approved_recipe(state.authority)
    state.budget.admit_child(recipe)
    allowance = state.budget.active_allowance()
    stop(state, log)
    deadline = time.monotonic() + allowance
    state.facts["launch"] = {"argv": list(recipe.argv), "active_deadline": deadline}
    log.append("launch_intent", state.facts["launch"])
    state.facts.pop("process_members", None)
    child = _launch(state.authority)
    outcome: dict[str, Any] = {}
    released = False
    try:
        record = identity(child.pid)
        require(record["pid"] == record["pgid"], "worker_session")
        state.facts["process_record"] = {**record, "stopped": False}
        _ready(child, max(0.0, deadline - time.monotonic()))
        log.append("process_identity", {"process_identity": record, "argv": list(recipe.argv)})
        require(child.stdin is not None and time.monotonic() < deadline, "worker_release_deadline")
        assert child.stdin is not None
        released = True
        child.stdin.write(b"GO\n")
        child.stdin.flush()
        child.stdin.close()
        remaining = min(deadline - time.monotonic(), state.budget.active_allowance())
        require(remaining > 0, "active_exhausted")
        outcome = _wait_outcome(child, remaining)
        if outcome:
            state.facts["child_outcome"] = outcome
            log.append("child_terminal", {"child_outcome": outcome})
        state.budget.observe()
    finally:
        if released:
            _finish_child(child, state, log, outcome)
        else:
            _finish_unreleased(child, state, log)
    return {"child_allowance_seconds": allowance, **({"child_outcome": outcome} if outcome else {})}


def _wait_outcome(child: Any, remaining: float) -> dict[str, Any]:
    try:
        code = child.wait(timeout=remaining)
    except subprocess.TimeoutExpired as error:
        return {"kind": "timeout", "timeout_seconds": error.timeout, "error": repr(error)}
    require(type(code) is int, "worker_returncode")
    if code == 0:
        return {}
    return {"kind": "nonzero", "returncode": code, "error": f"worker_returncode={code}"}


def _launch(authority: Authority) -> Any:
    arguments = [
        sys.executable,
        "-I",
        "-B",
        "-S",
        str(Path(__file__).with_name("r4_controller.py")),
    ]
    arguments += ["probe-worker", "--authority", str(authority.source)]
    return subprocess.Popen(  # noqa: S603
        arguments,
        start_new_session=True,
        env={"PATH": "/usr/bin:/bin"},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _collect_unreleased(child: Any, state: RecoveryState) -> None:
    if child.poll() is not None:
        return
    remaining = min(5.0, state.budget.remaining())
    if remaining <= 0:
        return
    try:
        child.wait(timeout=remaining)
    except subprocess.TimeoutExpired:
        pass


def _finish_unreleased(child: Any, state: RecoveryState, log: DurableLog) -> None:
    try:
        if child.stdin is not None:
            child.stdin.close()
        _collect_unreleased(child, state)
        stop(state, log)
    finally:
        for stream in (child.stdin, child.stdout, child.stderr):
            if stream is not None:
                stream.close()


def _finish_child(
    child: Any, state: RecoveryState, log: DurableLog, outcome: dict[str, Any]
) -> None:
    try:
        if child.poll() is None:
            stop(state, log)
            child.wait(timeout=state.budget.timeout())
        state.facts["process_record"]["stopped"] = True
        stop(state, log)
        if outcome:
            _capture_output(child, outcome)
            log.append("child_outcome", {"child_outcome": outcome})
    finally:
        for stream in (child.stdin, child.stdout, child.stderr):
            if stream is not None:
                stream.close()


def _capture_output(child: Any, outcome: dict[str, Any]) -> None:
    for name in ("stdout", "stderr"):
        stream = getattr(child, name)
        require(stream is not None, "worker_output")
        try:
            os.set_blocking(stream.fileno(), False)
        except io.UnsupportedOperation:
            pass
        raw = stream.read(65537)
        outcome[name + "_incomplete"] = raw is None
        raw = b"" if raw is None else raw
        require(isinstance(raw, bytes), "worker_output_type")
        outcome[name] = raw[:65536].decode("utf-8", errors="replace")
        outcome[name + "_truncated"] = len(raw) > 65536


def worker(authority: Authority, output: Path) -> None:
    """Executa a receita somente após identidade e liberação duráveis concordantes."""
    sys.stdout.write("READY\n")
    sys.stdout.flush()
    require(sys.stdin.buffer.readline(4) == b"GO\n", "worker_release_token")
    checkpoint = mapping(json.loads(read_owned(authority.root, str(output / "checkpoint.json"))))
    binding = {"authority_sha256": authority.sha256, "directory": path_identity(output)}
    require(checkpoint.get("binding") == binding, "worker_checkpoint_binding")
    budget = Budget(json.loads(json.dumps(authority.raw["accounting"])))
    budget.restore(mapping(checkpoint.get("accounting")))
    recipe = approved_recipe(authority)
    budget.admit_child(recipe)
    facts = mapping(checkpoint.get("snapshot"))
    record = mapping(facts.get("process_record"))
    current = identity(os.getpid())
    require(record == {**current, "stopped": False}, "worker_identity")
    require(facts.get("launch", {}).get("argv") == list(recipe.argv), "worker_argv")
    require(time.monotonic() < facts["launch"]["active_deadline"], "worker_deadline")
    _worker_committed(authority, checkpoint, current)
    os.execve(recipe.argv[0], list(recipe.argv), {"PATH": "/usr/bin:/bin"})  # noqa: S606


def _worker_committed(
    authority: Authority, checkpoint: dict[str, Any], current: dict[str, Any]
) -> None:
    budget = Budget(json.loads(json.dumps(authority.raw["accounting"])))
    log = DurableLog(authority.supervisor(), authority, budget)
    rows = log._events(authority.supervisor() / "events.jsonl")
    require(checkpoint.get("sequence") == len(rows) and rows, "worker_committed_sequence")
    require(checkpoint.get("head") == rows[-1]["hash"], "worker_committed_head")
    require(checkpoint.get("snapshot") == rows[-1]["snapshot"], "worker_committed_snapshot")
    require(any(row.get("process_identity") == current for row in rows), "worker_identity_missing")
    require(rows[-1]["kind"] == "process_identity", "worker_release_order")


def _bound_members(
    state: RecoveryState, record: dict[str, Any], members: list[dict[str, Any]]
) -> None:
    current = {key: record[key] for key in ("pid", "pgid", "start_ticks", "boot_id")}
    bound = state.facts.get("process_members")
    if bound is None:
        state.facts["process_members"] = {"process": current, "members": members}
        return
    require(bound["process"] == current, "group_identity_drift")
    expected = {row["pid"]: row["start_ticks"] for row in bound["members"]}
    require(
        all(expected.get(row["pid"]) == row["start_ticks"] for row in members),
        "unknown_group_member",
    )
