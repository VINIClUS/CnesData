"""Contrato finito de evidência bruta; nenhuma operação de I/O ou processo."""

from __future__ import annotations

import json
from itertools import pairwise
from os import waitstatus_to_exitcode
from typing import Any

from r4_controller_native_worker_calibration import RECIPE, event, one, serialize, sha

FIELDS = {
    "debit": "attempt argv options",
    "spawn": "pid argv options",
    "fsync": "fd device inode mode",
    "proc": "record sid raw_hex cmdline_hex boot_raw_hex",
    "sut_stat": "pid raw_hex",
    "getpgid": "pid result",
    "synthetic_A_absent": "pid",
    "synthetic_A_waitpid": "pid options",
    "durable_before_go": "proof",
    "invalid_head_before_go": "proof",
    "exec_observed": "record cmdline_hex",
    "companion_return": "result files",
    "companion_verified": "unchanged",
    "public_return": "result",
    "pipe_line": "pipe raw_hex",
    "pipe_read": "pipe raw_hex actual_count truncated",
    "go_write": "raw_hex count",
    "go_flush": "",
    "pipe_close": "pipe",
    "wait_call": "pid requested deadline",
    "wait_attempt": "pid timeout",
    "wait_timeout": "pid remaining",
    "wait_result": "pid result returncode",
    "poll_call": "pid",
    "poll": "pid result returncode",
    "waitpid_call": "pid options",
    "waitpid_result": "pid result",
    "waitpid_echild": "pid",
    "docker_synthetic": "argv options",
    "docker_synthetic_result": "returncode stdout stderr",
    "stat_absent": "pid path error",
    "external_stat_fault": "path error",
}


def blob(row: dict[str, Any]) -> bytes:
    raw = bytes.fromhex(row["raw_hex"])
    assert sha(raw) == row["sha256"]
    assert row["device"] >= 0
    assert row["inode"] > 0
    assert row["mode"] & 0o170000 == 0o100000
    assert len(raw) <= 8388608
    return raw


def synced(proof: dict[str, Any], events: list[dict[str, Any]]) -> None:
    observed = {(r["device"], r["inode"]) for r in event(events, "fsync")}
    assert all((f["device"], f["inode"]) in observed for f in proof["files"])
    assert tuple(proof["output_identity"]) in observed


def account_progress(original: dict[str, Any], saved: dict[str, Any]) -> None:
    for key in ("boot_id", "container_ids", "id_deadlines"):
        assert saved[key] == original[key]
    assert saved["last_monotonic"] >= original["last_monotonic"]
    assert saved["elapsed_seconds"] >= original["elapsed_seconds"]
    assert (
        saved["elapsed_seconds"]
        >= original["elapsed_seconds"]
        + (saved["last_monotonic"] - original["last_monotonic"])
        - 0.000001
    )


def durable(proof: dict[str, Any], identity: dict[str, Any]) -> dict[str, Any]:
    authority = json.loads(blob(proof["authority_file"]))
    files = proof["files"]
    assert len(files) == 2
    assert files[0]["path"].endswith("/supervisor/events.jsonl")
    assert files[1]["path"].endswith("/supervisor/checkpoint.json")
    rows = [json.loads(line) for line in blob(files[0]).splitlines()]
    checkpoint = json.loads(blob(files[1]))
    assert checkpoint == proof["checkpoint"]
    expected = {
        "authority_sha256": proof["authority_file"]["sha256"],
        "directory": proof["output_identity"],
    }
    assert checkpoint["binding"] == expected
    previous, head = authority["accounting"], "0" * 64
    for sequence, row in enumerate(rows, 1):
        assert row["sequence"] == sequence
        assert row["previous_hash"] == head
        assert row["authority_sha256"] == expected["authority_sha256"]
        assert row["operation_id"] == f"{row['authority_sha256']}:{sequence}"
        assert row["hash"] == sha(serialize({k: v for k, v in row.items() if k != "hash"}))
        account_progress(previous, row["accounting"])
        previous, head = row["accounting"], row["hash"]
    assert rows
    assert checkpoint["sequence"] == len(rows)
    assert checkpoint["head"] == head
    assert checkpoint["snapshot"] == rows[-1]["snapshot"]
    assert rows[-1]["kind"] == "process_identity"
    assert rows[-1]["process_identity"] == identity
    assert proof["record"] == identity
    assert checkpoint["snapshot"]["process_record"] == {**identity, "stopped": False}
    assert checkpoint["snapshot"]["launch"]["argv"] == RECIPE
    account_progress(previous, checkpoint["accounting"])
    return checkpoint


def raw_identity(row: dict[str, Any], identity: dict[str, Any]) -> bytes:
    raw = bytes.fromhex(row["raw_hex"])
    fields = raw.rsplit(b")", 1)[-1].split()
    assert int(raw.split(b"(", 1)[0]) == identity["pid"]
    assert int(fields[2]) == identity["pgid"] == identity["pid"]
    assert int(fields[3]) == row["sid"] == identity["pid"]
    assert fields[19].decode() == identity["start_ticks"]
    assert bytes.fromhex(row["boot_raw_hex"]).decode().strip() == identity["boot_id"]
    assert row["record"] == identity
    return fields[0]


def transcript(proof: dict[str, Any]) -> None:
    rows, case = proof["events"], proof["case"]
    assert rows
    assert all(a["time"] <= b["time"] for a, b in pairwise(rows))
    assert 0 <= proof["end"] - proof["start"] <= 5
    assert 0 <= proof["lane_elapsed"] <= 30
    assert proof["end"] - proof["lane_begin"] <= proof["lane_elapsed"]
    owner = "harness/N3" if case == "N3" else "controller/" + case
    for row in rows:
        assert row["kind"] in FIELDS, row["kind"]
        assert set(row) == {"kind", "time", "actor", *FIELDS[row["kind"]].split()}
        assert proof["lane_begin"] <= row["time"] <= proof["end"]
        actor_scope(row, case, owner)
    for name, count in case_counts(case).items():
        assert len(event(rows, name)) == count, name
    assert proof["case"] in {"N1", "N2", "N3"}
    for row in event(rows, "proc"):
        raw_identity(row, proof["identity"])
    returned = one(rows, "public_return")
    assert returned["result"] == proof["result"]
    absence = one(rows, "stat_absent")
    assert absence["pid"] == proof["pid"]
    assert absence["path"] == f"/proc/{proof['pid']}/stat"
    assert absence["error"] == "FileNotFoundError"
    assert returned["time"] < absence["time"]
    assert any(
        r["actor"] == "corroboration/" + case and returned["time"] < r["time"]
        for r in event(rows, "waitpid_echild")
    )
    assert proof["after_absent"]
    assert proof["corroboration"] == "ECHILD"
    assert proof["binding_checked"]
    assert proof["source_unchanged"]


def case_counts(case: str) -> dict[str, int]:
    return {
        "debit": 1,
        "spawn": 1,
        "public_return": 1,
        "pipe_line": 1,
        "stat_absent": 1,
        "go_write": int(case != "N2"),
        "go_flush": int(case != "N2"),
        "durable_before_go": int(case == "N1"),
        "invalid_head_before_go": int(case == "N3"),
        "exec_observed": int(case == "N1"),
        "companion_return": int(case == "N1"),
        "companion_verified": int(case == "N1"),
        "external_stat_fault": int(case == "N2"),
    }


def launch(proof: dict[str, Any]) -> None:
    rows = proof["events"]
    debit, spawn = one(rows, "debit"), one(rows, "spawn")
    assert debit["attempt"] == {"N1": 1, "N2": 2, "N3": 3}[proof["case"]]
    assert debit["argv"] == spawn["argv"]
    assert debit["options"] == spawn["options"]
    argv = spawn["argv"]
    assert len(argv) == 8
    assert argv[:4] == RECIPE[:4]
    assert argv[4].endswith("/r4_controller.py")
    assert argv[5:7] == ["probe-worker", "--authority"]
    assert argv[-1] == proof["before"][0]["path"]
    assert spawn["pid"] == proof["pid"] == proof["identity"]["pid"]
    assert spawn["options"] == {
        "start_new_session": True,
        "env": {"PATH": "/usr/bin:/bin"},
        "stdin": -1,
        "stdout": -1,
        "stderr": -1,
    }
    ready = one(rows, "pipe_line")
    assert ready["pipe"] == "stdout"
    assert ready["raw_hex"] == b"READY\n".hex()
    assert proof["start"] <= debit["time"] <= spawn["time"] < ready["time"]
    assert ready["time"] <= proof["start"] + 0.5
    initial = event(rows, "proc")[0]
    assert spawn["time"] <= initial["time"] < ready["time"]
    assert bytes.fromhex(initial["cmdline_hex"]) == b"\0".join(v.encode() for v in argv) + b"\0"


def pipe_bytes(proof: dict[str, Any]) -> None:
    rows = proof["events"]
    for name in ("stdout", "stderr"):
        captured = pipe_capture(rows, name)
        assert captured == bytes.fromhex(proof[name + "_hex"])
        assert len(captured) <= 65536
    assert proof["stderr_hex"] == ""
    closes = event(rows, "pipe_close")
    assert len(closes) == 3
    assert {r["pipe"] for r in closes} == {"stdin", "stdout", "stderr"}
    stdout = bytes.fromhex(proof["stdout_hex"])
    if proof["case"] == "N1":
        assert stdout == b"READY\n"
    else:
        lines = stdout.split(b"\n")
        assert len(lines) == 3
        assert lines[0] == b"READY"
        assert lines[2] == b""
        reason = "worker_release_token" if proof["case"] == "N2" else "worker_committed_head"
        message = "recovery_held reason=" + reason
        assert json.loads(lines[1]) == {
            "status": "HELD",
            "reason": message,
            "error": repr(RuntimeError(message)),
        }


def pipe_capture(rows: list[dict[str, Any]], name: str) -> bytes:
    captured = b""
    for row in rows:
        if row["kind"] not in {"pipe_line", "pipe_read"}:
            continue
        assert row["pipe"] in {"stdout", "stderr"}
        raw = bytes.fromhex(row["raw_hex"])
        if row["kind"] == "pipe_read":
            assert not row["truncated"]
            assert row["actual_count"] == len(raw)
        if row["pipe"] == name:
            captured += raw
    return captured


def collection(proof: dict[str, Any]) -> dict[str, Any]:
    rows, pid = proof["events"], proof["pid"]
    for index, row in enumerate(rows):
        if row["kind"] == "waitpid_call":
            assert row["options"] in {0, 1}
            result = rows[index + 1]
            assert result["kind"] in {"waitpid_result", "waitpid_echild"}
            assert result["pid"] == row["pid"] == pid
            assert result["actor"] == row["actor"]
        if row["kind"] in {"waitpid_result", "waitpid_echild"}:
            assert index > 0
            assert rows[index - 1]["kind"] == "waitpid_call"
    reaps = [r for r in event(rows, "waitpid_result") if r["result"][0] == pid]
    assert len(reaps) == 1
    reaped = reaps[0]
    owner = "harness/N3" if proof["case"] == "N3" else "controller/" + proof["case"]
    assert reaped["actor"] == owner
    assert all(row["time"] >= reaped["time"] for row in event(rows, "waitpid_echild"))
    for row in event(rows, "waitpid_result"):
        assert len(row["result"]) == 2
        assert row["result"][0] in {0, pid}
        if row["result"][0] == 0:
            assert row["result"][1] == 0
            assert row["time"] < reaped["time"]
    assert waitstatus_to_exitcode(reaped["result"][1]) == proof["returncode"]
    terminal = actions(proof, reaped)
    assert reaped["time"] <= terminal["time"] < one(rows, "public_return")["time"]
    docker_dispatches(proof, reaped)
    return reaped


def actions(proof: dict[str, Any], reaped: dict[str, Any]) -> dict[str, Any]:
    pending: dict[str, Any] = {}
    terminal = []
    for row in proof["events"]:
        kind = row["kind"]
        if kind in {"wait_call", "poll_call"}:
            assert not pending
            pending = {"call": row, "attempt": None}
            assert row["pid"] == proof["pid"]
            assert row["actor"] == reaped["actor"]
            if kind == "wait_call":
                assert row["requested"] > 0
                assert (
                    row["time"]
                    < row["deadline"]
                    <= min(
                        proof["start"] + 4.5,
                        proof["lane_begin"] + 30,
                        row["time"] + row["requested"],
                    )
                )
        if kind in {"wait_attempt", "wait_timeout"}:
            wait_step(row, pending, proof["pid"])
        if kind == "waitpid_result" and row["result"][0] == proof["pid"]:
            assert pending["call"]["kind"] == "poll_call" or pending["attempt"] is not None
        if kind in {"wait_result", "poll"}:
            called = pending["call"]
            action_result(row, pending, proof)
            if row["result"] is not None:
                assert reaped["time"] <= row["time"]
                terminal.append((called, row))
            pending = {}
    assert not pending
    assert terminal
    called, result = terminal[0]
    assert called["time"] <= reaped["time"] <= result["time"]
    return result


def action_result(row: dict[str, Any], pending: dict[str, Any], proof: dict[str, Any]) -> None:
    called = pending["call"]
    assert called["kind"] == ("wait_call" if row["kind"] == "wait_result" else "poll_call")
    assert called["pid"] == row["pid"] == proof["pid"]
    assert called["actor"] == row["actor"]
    assert row["result"] == row["returncode"]
    if row["kind"] == "wait_result":
        assert pending["attempt"] is not None
    if row["result"] is not None:
        assert row["result"] == proof["returncode"]


def wait_step(row: dict[str, Any], pending: dict[str, Any], pid: int) -> None:
    called = pending["call"]
    assert called["kind"] == "wait_call"
    assert row["pid"] == pid
    assert row["actor"] == called["actor"]
    if row["kind"] == "wait_attempt":
        assert pending["attempt"] is None
        assert 0 < row["timeout"] <= 0.01
        assert row["time"] < called["deadline"]
        pending["attempt"] = row
    else:
        assert pending["attempt"] is not None
        assert row["remaining"] > 0
        pending["attempt"] = None


def release(proof: dict[str, Any], reaped: dict[str, Any]) -> None:
    rows, case = proof["events"], proof["case"]
    if case == "N2":
        fault = one(rows, "external_stat_fault")
        assert fault["path"] == f"/proc/{proof['pid']}/stat"
        assert fault["error"] == "PermissionError"
        close = next(r for r in event(rows, "pipe_close") if r["pipe"] == "stdin")
        assert one(rows, "pipe_line")["time"] < fault["time"] < close["time"] < reaped["time"]
        return
    name = "durable_before_go" if case == "N1" else "invalid_head_before_go"
    committed = one(rows, name)
    raw = committed["proof"] if case == "N1" else committed["proof"]["valid_before"]
    checkpoint = durable(raw, proof["identity"])
    assert raw["authority_file"]["path"] == one(rows, "spawn")["argv"][-1]
    synced(raw, [r for r in rows if r["time"] <= committed["time"]])
    go, flush = one(rows, "go_write"), one(rows, "go_flush")
    assert go["raw_hex"] == b"GO\n".hex()
    assert go["count"] == 3
    assert one(rows, "pipe_line")["time"] < committed["time"] < go["time"] <= flush["time"]
    assert flush["time"] <= proof["start"] + 0.5
    assert checkpoint["snapshot"]["launch"]["active_deadline"] > go["time"]
    if case == "N3":
        after = committed["proof"]["invalid_after"]
        changed = json.loads(blob(after))
        assert after["path"] == raw["files"][1]["path"]
        assert changed["head"] != checkpoint["head"]
        assert {**changed, "head": checkpoint["head"]} == checkpoint
    else:
        live(proof, reaped)


def live(proof: dict[str, Any], reaped: dict[str, Any]) -> None:
    rows = proof["events"]
    executed, returned, verified = (
        one(rows, name) for name in ("exec_observed", "companion_return", "companion_verified")
    )
    assert one(rows, "go_flush")["time"] < executed["time"] < returned["time"]
    assert returned["time"] < verified["time"] < reaped["time"]
    expected = (b"\0".join(s.encode() for s in RECIPE) + b"\0").hex()
    assert executed["record"] == proof["identity"]
    assert executed["cmdline_hex"] == expected
    for observed in (executed, verified):
        raw = rows[rows.index(observed) - 1]
        assert raw["kind"] == "proc"
        assert raw["cmdline_hex"] == expected
        assert raw_identity(raw, proof["identity"]) != b"Z"
    assert returned["result"] == proof["companion"]
    assert proof["companion"]["status"] == "HELD"
    assert proof["companion"]["reason"] == "recovery_held reason=process_identity"
    authority = next(f for f in returned["files"] if f["path"].endswith("/authority.json"))
    assert authority["path"] != proof["before"][0]["path"]
    wrong = {**proof["identity"], "start_ticks": str(int(proof["identity"]["start_ticks"]) + 1)}
    assert json.loads(blob(authority))["process"] == {**wrong, "stopped": False}
    assert verified["unchanged"] is True


def oracle(proof: dict[str, Any]) -> None:
    assert proof["durable"] == [json.loads(line) for line in blob(proof["after"][6]).splitlines()]
    assert proof["snapshot"] == json.loads(blob(proof["after"][5]))["snapshot"]
    assert proof["durable_kinds"] == [row["kind"] for row in proof["durable"]]
    transcript(proof)
    launch(proof)
    pipe_bytes(proof)
    reaped = collection(proof)
    release(proof, reaped)
    if proof["case"] == "N1":
        assert proof["returncode"] == 0
        assert proof["result"]["status"] == "CLOSED"
        assert not proof["synthetic_objects"]
        assert all(row["absent"] and row["directory_absent"] for row in proof["configs"])
    else:
        assert proof["returncode"] == 2
        assert proof["result"]["status"] == "HELD"
        assert not event(proof["events"], "docker_synthetic")
        assert proof["configs_preserved"]
        assert all(not row.get("absent", False) for row in proof["configs"])
        if proof["case"] == "N2":
            assert proof["result"]["reason"] == "declared_first_owned_stat_fault"
            assert not {"closed", "child_terminal"}.intersection(proof["durable_kinds"])
            assert "child_outcome" not in proof["result"]
            snapshots = [proof["snapshot"], *(r["snapshot"] for r in proof["durable"])]
            assert all("child_outcome" not in row for row in snapshots)
            assert all(
                row.get("process_record", {}).get("pid") != proof["pid"] for row in snapshots
            )


def actor_scope(row: dict[str, Any], case: str, owner: str) -> None:
    if row["actor"] == "controller/N1-R":
        assert case == "N1"
        assert row["kind"] in {"fsync", "sut_stat", "getpgid", "companion_return"}
    elif row["actor"] == "corroboration/" + case:
        assert row["kind"] in {"waitpid_call", "waitpid_echild", "stat_absent"}
    else:
        assert row["actor"] == owner
        assert row["kind"] != "companion_return"


def docker_dispatches(proof: dict[str, Any], reaped: dict[str, Any]) -> None:
    rows = proof["events"]
    calls = event(rows, "docker_synthetic")
    assert len(calls) == len(event(rows, "docker_synthetic_result"))
    if proof["case"] != "N1":
        assert not calls
        return
    authority = json.loads(blob(proof["before"][0]))
    ledger = json.loads(blob(proof["before"][1]))
    parent = ledger["containers"][0]["name"]
    root = proof["before"][0]["path"].removesuffix("/authority.json")
    cid, volume = "a" * 64, "b" * 64
    allowed = [
        ["context", "inspect", "default", "--format", "{{json .Endpoints.docker.Host}}"],
        ["container", "inspect", cid],
        ["container", "inspect", parent],
        ["volume", "inspect", volume],
        ["rm", "--force", cid],
        ["volume", "rm", volume],
        ["ps", "-aq", "--filter", "volume=" + volume],
        ["ps", "-aq", "--filter", "label=io.cnesdata.r4.run=" + authority["run_id"]],
        ["volume", "ls", "-q", "--filter", "label=io.cnesdata.r4.run=" + authority["run_id"]],
    ]
    for row in calls:
        assert row["actor"] == "controller/N1"
        assert row["time"] > reaped["time"]
        assert row["argv"][:5] == [
            "/usr/bin/docker",
            "--config",
            root + "/recovery-config",
            "--context",
            "default",
        ]
        assert row["argv"][5:] in allowed
        options = row["options"]
        assert 0 < options["timeout"] <= 5
        assert options == {
            "check": False,
            "capture_output": True,
            "text": True,
            "timeout": options["timeout"],
            "env": {"PATH": "/usr/bin:/bin"},
        }
        result = rows[rows.index(row) + 1]
        assert result["kind"] == "docker_synthetic_result"
        assert result["actor"] == row["actor"]
    for args in (["rm", "--force", cid], ["volume", "rm", volume]):
        assert sum(row["argv"][5:] == args for row in calls) == 1
