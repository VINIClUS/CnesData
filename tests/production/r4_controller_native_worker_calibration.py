"""Fixtures e controles finitos puros; nenhuma importação de produtor de I/O."""

from __future__ import annotations

import hashlib
import json
import sys
from io import BytesIO
from os import waitstatus_to_exitcode
from types import SimpleNamespace
from typing import Any

RECIPE = [sys.executable, "-I", "-B", "-S", "-c", "import time; time.sleep(4)"]


def serialize(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def event(rows: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["kind"] == name]


def one(rows: list[dict[str, Any]], name: str) -> dict[str, Any]:
    found = event(rows, name)
    assert len(found) == 1, name
    return found[0]


def artifact(name: str, raw: bytes, inode: int) -> dict[str, Any]:
    return {
        "path": name,
        "device": 1,
        "inode": inode,
        "mode": 33152,
        "raw_hex": raw.hex(),
        "sha256": sha(raw),
    }


def calibration_durable(identity: dict[str, Any]) -> dict[str, Any]:
    account = {
        "boot_id": identity["boot_id"],
        "last_monotonic": 0,
        "elapsed_seconds": 20,
        "container_ids": ["a" * 64],
        "id_deadlines": {"a" * 64: 20},
    }
    authority = artifact(
        "/calibration/authority.json",
        serialize({"accounting": account, "run_id": "CALIBRATION"}) + b"\n",
        1,
    )
    snapshot = {
        "process_record": {**identity, "stopped": False},
        "launch": {"argv": RECIPE, "active_deadline": 9},
    }
    row = {
        "sequence": 1,
        "previous_hash": "0" * 64,
        "kind": "process_identity",
        "authority_sha256": authority["sha256"],
        "operation_id": authority["sha256"] + ":1",
        "process_identity": identity,
        "snapshot": snapshot,
        "accounting": account,
    }
    row["hash"] = sha(serialize(row))
    checkpoint = {
        "binding": {"authority_sha256": authority["sha256"], "directory": [1, 5]},
        "sequence": 1,
        "head": row["hash"],
        "snapshot": snapshot,
        "accounting": account,
    }
    files = [
        artifact("/calibration/supervisor/events.jsonl", serialize(row) + b"\n", 2),
        artifact("/calibration/supervisor/checkpoint.json", serialize(checkpoint) + b"\n", 3),
    ]
    return {
        "authority_file": authority,
        "files": files,
        "checkpoint": checkpoint,
        "record": identity,
        "output_identity": [1, 5],
    }


def calibration_proc(identity: dict[str, Any], argv: list[str]) -> dict[str, Any]:
    fields = [
        "S",
        "1",
        str(identity["pid"]),
        str(identity["pid"]),
        *(["0"] * 15),
        identity["start_ticks"],
    ]
    raw = f"{identity['pid']} (calibration) " + " ".join(fields)
    return {
        "record": identity,
        "sid": identity["pid"],
        "raw_hex": raw.encode().hex(),
        "cmdline_hex": (b"\0".join(s.encode() for s in argv) + b"\0").hex(),
        "boot_raw_hex": (identity["boot_id"] + "\n").encode().hex(),
    }


def refusal_bytes(case: str) -> bytes:
    reason = "worker_release_token" if case == "N2" else "worker_committed_head"
    message = "recovery_held reason=" + reason
    return (
        serialize({"status": "HELD", "reason": message, "error": repr(RuntimeError(message))})
        + b"\n"
    )


def calibration(case: str, fault: str = "") -> dict[str, Any]:
    poll, case = case == "N2-poll", case.removesuffix("-poll")
    identity = {"pid": 71, "pgid": 71, "start_ticks": "17", "boot_id": "CALIBRATION"}
    committed = calibration_durable(identity)
    history = b"" if case == "N2" else bytes.fromhex(committed["files"][0]["raw_hex"])
    facts = {
        "case": case,
        "pid": 71,
        "identity": identity,
        "start": 0,
        "end": 4.4,
        "lane_begin": 0,
        "lane_elapsed": 4.4,
        "after_absent": True,
        "corroboration": "ECHILD",
        "binding_checked": True,
        "source_unchanged": True,
        "returncode": 0 if case == "N1" else 2,
        "result": {"status": "CLOSED" if case == "N1" else "HELD"},
        "configs": [{"absent": case == "N1", "directory_absent": case == "N1"}] * 2,
        "configs_preserved": case != "N1",
        "synthetic_objects": {},
        "snapshot": {} if case == "N2" else committed["checkpoint"]["snapshot"],
        "durable": [json.loads(line) for line in history.splitlines()],
        "before": [
            committed["authority_file"],
            artifact(
                "/calibration/runtime/ledger.json",
                serialize({"containers": [{"name": "calibration-parent"}]}),
                6,
            ),
        ],
        "companion": {"status": "HELD", "reason": "recovery_held reason=process_identity"},
        "stdout_hex": (b"READY\n" + (b"" if case == "N1" else refusal_bytes(case))).hex(),
        "stderr_hex": "",
    }
    if case == "N2":
        facts["result"]["reason"] = "declared_first_owned_stat_fault"
    facts["durable_kinds"] = [row["kind"] for row in facts["durable"]]
    checkpoint = serialize({**committed["checkpoint"], "snapshot": facts["snapshot"]})
    facts["after"] = [{"path": "/calibration/unused"}] * 5 + [
        artifact("/calibration/supervisor/checkpoint.json", checkpoint, 3),
        artifact("/calibration/supervisor/events.jsonl", history, 2),
    ]
    facts["events"] = calibration_events(facts, committed, poll)
    mutate_calibration(facts, fault)
    return facts


def calibration_events(proof: dict[str, Any], committed: dict[str, Any], poll: bool) -> Any:
    case, identity = proof["case"], proof["identity"]
    actor = "harness/N3" if case == "N3" else "controller/" + case
    argv = [
        *RECIPE[:4],
        "/calibration/r4_controller.py",
        "probe-worker",
        "--authority",
        "/calibration/authority.json",
    ]
    options = {
        "start_new_session": True,
        "env": {"PATH": "/usr/bin:/bin"},
        "stdin": -1,
        "stdout": -1,
        "stderr": -1,
    }
    rows = [
        (
            "debit",
            0,
            {"attempt": {"N1": 1, "N2": 2, "N3": 3}[case], "argv": argv, "options": options},
        ),
        ("spawn", 0.01, {"pid": 71, "argv": argv, "options": options}),
        ("proc", 0.02, calibration_proc(identity, argv)),
        ("pipe_line", 0.05, {"pipe": "stdout", "raw_hex": b"READY\n".hex()}),
    ]
    rows += [
        ("fsync", 0.06 + inode / 10000, {"fd": inode, "device": 1, "inode": inode, "mode": 33152})
        for inode in (2, 3, 5)
    ]
    rows += calibration_release(proof, committed)
    rows += calibration_terminal(proof, poll)
    rows += calibration_docker() if case == "N1" else []
    result = [{"kind": kind, "time": tick, "actor": actor, **values} for kind, tick, values in rows]
    for row in result:
        if row["kind"] == "companion_return":
            row["actor"] = "controller/N1-R"
    result += calibration_corroboration(case)
    return sorted(result, key=lambda row: row["time"])


def calibration_corroboration(case: str) -> Any:
    rows = [
        ("waitpid_call", 4.31, {"pid": 71, "options": 1}),
        ("waitpid_echild", 4.32, {"pid": 71}),
        ("stat_absent", 4.33, {"pid": 71, "path": "/proc/71/stat", "error": "FileNotFoundError"}),
    ]
    return [
        {"kind": name, "time": tick, "actor": "corroboration/" + case, **data}
        for name, tick, data in rows
    ]


def calibration_terminal(proof: dict[str, Any], poll: bool) -> Any:
    rows = (
        [("poll_call", 4.24, {"pid": 71})]
        if poll
        else [
            ("wait_call", 0.23, {"pid": 71, "requested": 5, "deadline": 4.5}),
            ("wait_attempt", 4.24, {"pid": 71, "timeout": 0.01}),
        ]
    )
    rows += [
        ("waitpid_call", 4.245, {"pid": 71, "options": 1}),
        ("waitpid_result", 4.25, {"pid": 71, "result": [71, proof["returncode"] * 256]}),
        (
            "poll" if poll else "wait_result",
            4.26,
            {"pid": 71, "result": proof["returncode"], "returncode": proof["returncode"]},
        ),
    ]
    for name in ("stdout", "stderr"):
        raw = bytes.fromhex(proof[name + "_hex"])[6:] if name == "stdout" else b""
        rows += [
            (
                "pipe_read",
                4.27,
                {"pipe": name, "raw_hex": raw.hex(), "actual_count": len(raw), "truncated": False},
            ),
            ("pipe_close", 4.28, {"pipe": name}),
        ]
    return [*rows, ("public_return", 4.3, {"result": proof["result"]})]


def calibration_docker() -> Any:
    rows = []
    prefix = ["/usr/bin/docker", "--config", "/calibration/recovery-config", "--context", "default"]
    for tick, argv in ((4.281, ["rm", "--force", "a" * 64]), (4.283, ["volume", "rm", "b" * 64])):
        rows += [
            (
                "docker_synthetic",
                tick,
                {
                    "argv": [*prefix, *argv],
                    "options": {
                        "check": False,
                        "capture_output": True,
                        "text": True,
                        "timeout": 5,
                        "env": {"PATH": "/usr/bin:/bin"},
                    },
                },
            ),
            (
                "docker_synthetic_result",
                tick + 0.001,
                {"returncode": 0, "stdout": "", "stderr": ""},
            ),
        ]
    return rows


def calibration_release(proof: dict[str, Any], committed: dict[str, Any]) -> Any:
    case = proof["case"]
    if case == "N2":
        return [
            ("external_stat_fault", 0.1, {"path": "/proc/71/stat", "error": "PermissionError"}),
            ("pipe_close", 0.2, {"pipe": "stdin"}),
        ]
    value = committed
    if case == "N3":
        changed = {**committed["checkpoint"], "head": "f" * 64}
        value = {
            "valid_before": committed,
            "invalid_after": artifact(
                "/calibration/supervisor/checkpoint.json", serialize(changed) + b"\n", 3
            ),
        }
    rows = [
        ("durable_before_go" if case == "N1" else "invalid_head_before_go", 0.1, {"proof": value}),
        ("go_write", 0.2, {"raw_hex": b"GO\n".hex(), "count": 3}),
        ("go_flush", 0.21, {}),
        ("pipe_close", 0.22, {"pipe": "stdin"}),
    ]
    return rows + (calibration_live(proof) if case == "N1" else [])


def calibration_live(proof: dict[str, Any]) -> Any:
    identity = proof["identity"]
    wrong = {**identity, "start_ticks": str(int(identity["start_ticks"]) + 1), "stopped": False}
    authority = artifact("/calibration/N1-R/authority.json", serialize({"process": wrong}), 11)
    proc = calibration_proc(identity, RECIPE)
    return [
        ("proc", 0.29, proc),
        ("exec_observed", 0.3, {"record": identity, "cmdline_hex": proc["cmdline_hex"]}),
        ("companion_return", 0.4, {"result": proof["companion"], "files": [authority]}),
        ("proc", 0.41, dict(proc)),
        ("companion_verified", 0.42, {"unchanged": True}),
    ]


def mutate_calibration(facts: dict[str, Any], fault: str) -> None:
    rows = facts["events"]
    removal = {
        "premature_go": "durable_before_go",
        "eof_without_collection": "wait_result",
        "missed_exec": "exec_observed",
        "missing_raw": "proc",
        "missing_call": "waitpid_call",
    }
    if fault in removal:
        facts["events"] = [r for r in rows if r["kind"] != removal[fault]]
    if fault in {"fake_returncode", "renewal"}:
        facts["returncode" if fault == "fake_returncode" else "start"] = 7
    if fault == "A_for_B":
        event(rows, "waitpid_result")[0]["result"][0] = 70
    if fault == "fake_reap":
        event(rows, "waitpid_result")[0]["actor"] = "fabricated"
    if fault in {"duplicate_spawn", "duplicate_go"}:
        rows.append(dict(one(rows, "spawn" if fault == "duplicate_spawn" else "go_write")))
    if fault in {"post_reap_exec", "post_reap_refusal"}:
        shift = 4 if fault == "post_reap_exec" else 3.9
        for row in rows:
            if (
                row["kind"] in {"wait_attempt", "wait_result", "waitpid_result"}
                or row["time"] == 4.245
            ):
                row["time"] -= shift
    mutate_payload(facts, fault)
    rows.sort(key=lambda row: row["time"])


def mutate_payload(facts: dict[str, Any], fault: str) -> None:
    rows = facts["events"]
    if fault == "unknown_dispatch":
        rows.append({"kind": "unknown_dispatch", "time": 4.31, "actor": "controller/N1"})
    if fault == "wrong_committed_identity":
        one(rows, "durable_before_go")["proof"] = calibration_durable(
            {**facts["identity"], "start_ticks": "18"}
        )
    if fault == "unknown_docker":
        event(rows, "docker_synthetic")[0]["argv"][5:] = ["run", "unapproved"]
    if fault == "missing_durable_bytes":
        del one(rows, "durable_before_go")["proof"]["files"][0]["raw_hex"]
    if fault in {"trailing_stdout", "intermediate_stdout", "stderr", "wrong_worker_guard"}:
        corrupt_output(facts, fault)


def corrupt_output(facts: dict[str, Any], fault: str) -> None:
    name = "stderr" if fault == "stderr" else "stdout"
    raw = bytes.fromhex(facts[name + "_hex"])
    if fault == "intermediate_stdout":
        raw = raw[:6] + b"unexpected\n" + raw[6:]
    elif fault == "wrong_worker_guard":
        raw = b"READY\n" + serialize({"status": "HELD", "reason": "worker_identity"}) + b"\n"
    else:
        raw += b"unexpected\n"
    facts[name + "_hex"] = raw.hex()
    captured = raw[6:] if name == "stdout" else raw
    record = next(r for r in event(facts["events"], "pipe_read") if r["pipe"] == name)
    record.update(raw_hex=captured.hex(), actual_count=len(captured))


def fence_fixture(fault: str) -> tuple[dict[str, Any], dict[str, Any]]:
    state = {
        "attempt": 1,
        "active": False,
        "stopped": False,
        "argv": ["BOUND_WORKER"],
        "now": 0.1,
        "lane_end": 30,
        "worker_start": 0,
    }
    actual = {
        "argv": ["BOUND_WORKER"],
        "options": {
            "start_new_session": True,
            "env": {"PATH": "/usr/bin:/bin"},
            "stdin": -1,
            "stdout": -1,
            "stderr": -1,
        },
    }
    if fault in {"argv", "options"}:
        actual[fault] = []
    elif fault:
        state[fault] = {"active": True, "stopped": True, "attempt": 4, "now": 0.6}[fault]
    return state, actual


class MemoryPipe(BytesIO):
    def fileno(self) -> int:
        return 71


class CleanupControl:
    def __init__(self, fault: str) -> None:
        self.fault, self.now = fault, 30.1 if fault == "expired" else 29.1
        self.rows: list[dict[str, Any]] = []
        self.signals: list[tuple[int, int]] = []
        self.waits: list[float] = []
        self.streams = [MemoryPipe(), MemoryPipe(), MemoryPipe()]
        self.handle = SimpleNamespace(
            pid=71,
            returncode=None,
            wait=self.wait,
            stdin=self.streams[0],
            stdout=self.streams[1],
            stderr=self.streams[2],
        )
        self.lane = SimpleNamespace(
            begin=0,
            started=29,
            stopped=False,
            proc=SimpleNamespace(query=self.query),
            emit=self.emit,
            real_signal=self.signal,
        )

    def query(self, pid: int) -> dict[str, Any]:
        assert pid == 71
        if self.fault == "query":
            raise PermissionError("finite_query")
        return {"record": {"pid": 72 if self.fault == "mismatch" else 71}}

    def emit(self, kind: str, **values: Any) -> None:
        self.rows.append({"kind": kind, **values})
        if (self.fault, kind) in {
            ("signal_cap", "cleanup_signal_intent"),
            ("wait_cap", "cleanup_wait_intent"),
        }:
            self.now = 30.1

    def signal(self, pid: int, signum: int) -> None:
        assert self.now < 30
        self.signals.append((pid, signum))

    def wait(self, timeout: float) -> int:
        assert 0 < timeout <= 30 - self.now
        self.waits.append(round(timeout, 6))
        raise TimeoutError("finite_wait")

    def persist(self, path: Any, value: dict[str, Any]) -> None:
        assert path.name in {"final-debit.json", "lane-overrun.json"}
        self.rows.append(value)
        if self.fault == "debit_overrun":
            self.now = 30.1


def pending_or_collected(facts: dict[str, Any]) -> None:
    if facts["returncode"] is None:
        assert not facts["collected"]
        assert facts["state"] == "pending"
    else:
        assert facts["collected"]
        assert facts["pid"] == facts["waitpid"][0]
        assert facts["returncode"] == waitstatus_to_exitcode(facts["waitpid"][1])


def launch_policy(state: dict[str, Any], actual: dict[str, Any]) -> None:
    assert 1 <= state["attempt"] <= 3
    assert not state["active"]
    assert not state["stopped"]
    assert actual["argv"] == state["argv"]
    assert actual["options"] == {
        "start_new_session": True,
        "env": {"PATH": "/usr/bin:/bin"},
        "stdin": -1,
        "stdout": -1,
        "stderr": -1,
    }
    assert state["now"] < min(state["lane_end"], state["worker_start"] + 0.5)
