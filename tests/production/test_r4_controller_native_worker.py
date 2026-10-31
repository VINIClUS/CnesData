"""Propostas nativas N1/N1-R/N2/N3; execução exige liberação separada explícita."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import r4_controller
import r4_controller_native_worker_support as native_support
from r4_controller_native_worker_calibration import (
    CleanupControl,
    calibration,
    fence_fixture,
    launch_policy,
    pending_or_collected,
)
from r4_controller_native_worker_oracle import oracle, synced
from r4_controller_native_worker_support import (
    RECIPE,
    Child,
    Proc,
    binding,
    committed,
    emergency,
    final_debit,
    fixture_files,
    invalid_head,
    make_trial,
    persist,
    prepare,
    seed_worker,
    source_bindings,
)

NODES = [
    "test_supervisao_nativa_e_recusa_identidade_viva",
    "test_recolhe_worker_nativo_apos_eof",
    "test_worker_nativo_recusa_head_divergente",
]


class Lane:
    def __init__(self, root: Path) -> None:
        self.root, self.begin = root, time.monotonic()
        root.mkdir()
        self.counter, self.stopped = 0, False
        self.creating = False
        self.child: Child | None = None
        self.case, self.actor, self.started = "", "harness", 0.0
        self.rows: list[dict[str, Any]] = []
        self.sources = source_bindings()
        persist(root / "sources-before.json", self.sources)
        persist(
            root / "tooling-context.json",
            {
                "utc": datetime.now(UTC).isoformat(),
                "cwd": os.getcwd(),
                "argv": sys.argv,
                "environment": dict(os.environ),
                "pid": os.getpid(),
                "role": "single test/controller runner; not a participant",
            },
        )
        self.real_spawn, self.real_signal = subprocess.Popen, os.killpg
        self.proc = Proc(self)
        self.companion: dict[str, Any] = {}
        self.exec_seen = False
        self.trial: Any = None
        self.other: Any = None
        self.before: list[dict[str, Any]] = []
        persist(root / "lane.json", self.state())

    def state(self) -> dict[str, Any]:
        return {
            "attempts": self.counter,
            "stopped": self.stopped,
            "begin": self.begin,
            "active_pid": None if self.child is None else self.child.pid,
            "case": self.case,
            "cap": 3,
            "workers_per_case": 1,
            "scope": "owned direct child; synthetic A absence; synthetic Docker inventory",
        }

    def emit(self, kind: str, **values: Any) -> None:
        self.rows.append({"kind": kind, "time": time.monotonic(), "actor": self.actor, **values})

    def admit(self, case: str) -> None:
        assert not self.stopped
        assert self.child is None
        assert time.monotonic() < self.begin + 30
        assert case == ["N1", "N2", "N3"][self.counter]
        self.case, self.rows, self.exec_seen = case, [], False
        self.record_io = True
        self.started = 0.0
        self.actor = "harness/" + case
        self.trial = make_trial(self.root / case)
        prepare(self.trial)
        self.before = fixture_files(self.trial)
        if case == "N1":
            self.other = make_trial(self.root / "N1-R")
            prepare(self.other)

    def deny(self, *args: Any, **kwargs: Any) -> Any:
        self.emit("denied", args=repr(args), kwargs=repr(kwargs))
        self.stopped = True
        persist(self.root / "lane.json", self.state())
        raise AssertionError("unapproved_external_operation")

    def spawn(self, argv: list[str], **kwargs: Any) -> Any:
        if self.started == 0:
            self.started = time.monotonic()
        self.counter += 1
        self.emit("debit", attempt=self.counter, argv=argv, options=kwargs)
        persist(self.root / "lane.json", self.state())
        persist(
            self.root / f"attempt-{self.counter}.json",
            {**self.state(), "worker_start": self.started, "argv": argv, "options": kwargs},
        )
        try:
            return self.spawn_checked(argv, kwargs)
        except BaseException:
            self.stopped = True
            persist(self.root / "lane.json", self.state())
            raise

    def spawn_checked(self, argv: list[str], options: dict[str, Any]) -> Any:
        assert self.counter == {"N1": 1, "N2": 2, "N3": 3}[self.case]
        expected = [
            sys.executable,
            "-I",
            "-B",
            "-S",
            r4_controller.__file__,
            "probe-worker",
            "--authority",
            str(self.trial.root / "authority.json"),
        ]
        launch_policy(
            {
                "attempt": self.counter,
                "active": self.child is not None,
                "stopped": self.stopped,
                "argv": expected,
                "now": time.monotonic(),
                "lane_end": self.begin + 30,
                "worker_start": self.started,
            },
            {"argv": argv, "options": options},
        )
        assert self.sources == source_bindings()
        assert self.trial.authority["child"] == {"argv": RECIPE, "env": {"PATH": "/usr/bin:/bin"}}
        assert time.monotonic() < min(self.begin + 30, self.started + 0.5)
        self.creating = True
        try:
            handle = self.real_spawn(argv, **options)
        finally:
            self.creating = False
        self.child = Child(self, handle)
        self.emit("spawn", pid=handle.pid, argv=argv, options=options)
        self.child.identity = self.proc.query(handle.pid)["record"]
        persist(self.root / "lane.json", self.state())
        return self.child

    def before_go(self) -> None:
        assert self.child is not None
        assert time.monotonic() <= self.started + 0.5
        current = self.proc.query(self.child.pid)["record"]
        assert current == self.child.identity
        if self.case == "N3":
            bad_head = invalid_head(self.trial, current)
            synced(bad_head["valid_before"], self.rows)
            self.emit("invalid_head_before_go", proof=bad_head)
        else:
            assert self.case == "N1"
            proof = committed(self.trial, current)
            synced(proof, self.rows)
            self.emit("durable_before_go", proof=proof)

    def observe_exec(self) -> None:
        assert self.child is not None
        try:
            observation = self.proc.query(self.child.pid)
        except (FileNotFoundError, ProcessLookupError):
            return
        assert observation["record"] == self.child.identity
        expected = b"\0".join(s.encode() for s in RECIPE) + b"\0"
        if observation["cmdline"] == expected and not self.exec_seen:
            self.exec_seen = True
            self.emit("exec_observed", record=observation["record"], cmdline_hex=expected.hex())
            assert self.case == "N1", "unexpected_exec"
            self.live_refusal(observation)

    def live_refusal(self, before: dict[str, Any]) -> None:
        assert time.monotonic() < self.started + 4.0
        record = dict(before["record"])
        record["start_ticks"] = str(int(record["start_ticks"]) + 1)
        self.other.authority["process"] = {**record, "stopped": False}
        previous, self.actor = self.actor, "controller/N1-R"
        try:
            self.companion = self.other.invoke("recover")
            self.emit("companion_return", result=self.companion, files=fixture_files(self.other))
        finally:
            self.actor = previous
        after = self.proc.query(before["record"]["pid"])
        assert after == before
        assert time.monotonic() < self.started + 4.5
        self.emit("companion_verified", unchanged=after == before)

    def docker(self, argv: list[str], **kwargs: Any) -> Any:
        self.emit("docker_synthetic", argv=argv, options=kwargs)
        assert self.case == "N1"
        assert self.actor == "controller/N1"
        try:
            result = self.trial.docker(argv, **kwargs)
        except AssertionError:
            return self.deny(argv, **kwargs)
        self.emit(
            "docker_synthetic_result",
            returncode=result.returncode,
            stdout=result.stdout,
            stderr=result.stderr,
        )
        return result

    def install(self, patch: pytest.MonkeyPatch) -> None:
        patch.setattr(subprocess, "Popen", self.spawn)
        patch.setattr(subprocess, "run", self.docker)
        patch.setattr(Path, "read_text", lambda p, *a, **kw: self.proc.read(p, *a, **kw))
        patch.setattr(Path, "iterdir", self.proc.directories)
        patch.setattr(os, "getpgid", self.proc.group)
        patch.setattr(os, "waitpid", self.proc.reap)
        patch.setattr(os, "fsync", self.proc.sync)
        patch.setattr(vars(subprocess)["_del_safe"], "waitpid", self.proc.reap)
        names = [name for name in dir(os) if name.startswith(("exec", "spawn", "posix_spawn"))]
        for name in [*names, "kill", "killpg", "fork", "forkpty", "system"]:
            if hasattr(os, name):
                patch.setattr(os, name, self.deny)

    def finish(self, result: dict[str, Any]) -> None:
        child = self.child
        assert child is not None
        child.close()
        self.actor = "corroboration/" + self.case
        with pytest.raises(ChildProcessError):
            self.proc.reap(child.pid, os.WNOHANG)
        with pytest.raises(FileNotFoundError):
            self.proc.read_bytes(Path(f"/proc/{child.pid}/stat"))
        self.emit(
            "stat_absent", pid=child.pid, path=f"/proc/{child.pid}/stat", error="FileNotFoundError"
        )
        after = fixture_files(self.trial)
        checkpoint = json.loads((self.trial.root / "supervisor/checkpoint.json").read_bytes())
        history = (self.trial.root / "supervisor/events.jsonl").read_bytes()
        source_unchanged = self.sources == source_bindings()
        proof = {
            "case": self.case,
            "pid": child.pid,
            "identity": child.identity,
            "events": self.rows,
            "start": self.started,
            "end": time.monotonic(),
            "lane_begin": self.begin,
            "lane_elapsed": time.monotonic() - self.begin,
            "result": result,
            "returncode": child.returncode,
            "stdout_hex": bytes(child.stdout.raw).hex(),
            "stderr_hex": bytes(child.stderr.raw).hex(),
            "corroboration": "ECHILD",
            "after_absent": True,
            "companion": self.companion,
            "configs": configurations(self.trial),
            "configs_preserved": self.before[3:5] == after[3:5],
            "binding_checked": checkpoint["binding"] == binding(self.trial),
            "durable_kinds": [json.loads(line)["kind"] for line in history.splitlines()],
            "durable": [json.loads(line) for line in history.splitlines()],
            "snapshot": checkpoint["snapshot"],
            "source_unchanged": source_unchanged,
            "before": self.before,
            "after": after,
            "synthetic_objects": self.trial.objects,
        }
        persist(self.root / (self.case + ".json"), proof)
        oracle(proof)
        self.child = None
        persist(self.root / "lane.json", self.state())
        assert time.monotonic() <= min(self.started + 5, self.begin + 30)


def configurations(trial: Any) -> list[dict[str, Any]]:
    rows = fixture_files(trial)[3:5]
    for row in rows:
        directory = Path(row["path"]).parent
        row["directory_absent"] = not directory.exists()
        assert not directory.is_symlink()
        if directory.exists():
            current = directory.lstat()
            row["directory_identity"] = [current.st_dev, current.st_ino]
    return rows


@pytest.fixture(scope="module")
def native_lane(request: pytest.FixtureRequest) -> Any:
    assert os.environ.get("CNES_R4_NATIVE_RELEASE") == "reviewed-three-workers-no-retry"
    assert [item.name for item in request.session.items] == NODES
    root = Path(os.environ["CNES_R4_NATIVE_EVIDENCE"])
    assert root.is_absolute()
    assert not root.exists()
    lane = Lane(root)
    try:
        yield lane
    finally:
        persist(root / "sources-after.json", source_bindings())
        assert lane.child is None
        assert not lane.stopped
        assert lane.counter == 3
        persist(root / "sources-before-after.json", lane.sources)
        assert lane.sources == source_bindings()
        final_debit(lane)


def execute(lane: Lane, case: str, patch: pytest.MonkeyPatch) -> None:
    result: dict[str, Any] = {}
    try:
        lane.admit(case)
        with patch.context() as local:
            lane.install(local)
            lane.actor = "harness/N3" if case == "N3" else "controller/" + case
            result = manual_worker(lane) if case == "N3" else lane.trial.invoke("supervise")
            lane.emit("public_return", result=result)
            lane.record_io = False
            lane.finish(result)
    except BaseException as error:
        lane.stopped = True
        lane.emit("case_failed", error=repr(error), result=result)
        try:
            with patch.context() as cleanup:
                lane.install(cleanup)
                lane.actor = "cleanup/" + case
                emergency(lane)
        finally:
            lane.record_io = False
            persist(
                lane.root / (case + "-failure.json"),
                {
                    "state": lane.state(),
                    "events": lane.rows,
                    "end": time.monotonic(),
                    "inputs_before": lane.before,
                    "inputs_after": [] if lane.trial is None else fixture_files(lane.trial),
                },
            )
        raise


def manual_worker(lane: Lane) -> dict[str, Any]:
    seed_worker(lane.trial)
    argv = [
        sys.executable,
        "-I",
        "-B",
        "-S",
        r4_controller.__file__,
        "probe-worker",
        "--authority",
        str(lane.trial.root / "authority.json"),
    ]
    child: Any = subprocess.Popen(  # noqa: S603
        argv,
        start_new_session=True,
        env={"PATH": "/usr/bin:/bin"},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    child.ready()
    child.stdin.write(b"GO\n")
    child.stdin.flush()
    child.stdin.close()
    child.wait(timeout=5)
    child.close()
    return json.loads(bytes(child.stdout.raw).splitlines()[-1])


@pytest.mark.integration
def test_supervisao_nativa_e_recusa_identidade_viva(native_lane: Lane, monkeypatch: Any) -> None:
    execute(native_lane, "N1", monkeypatch)


@pytest.mark.integration
def test_recolhe_worker_nativo_apos_eof(native_lane: Lane, monkeypatch: Any) -> None:
    execute(native_lane, "N2", monkeypatch)


@pytest.mark.integration
def test_worker_nativo_recusa_head_divergente(native_lane: Lane, monkeypatch: Any) -> None:
    execute(native_lane, "N3", monkeypatch)


@pytest.mark.parametrize("case", ["N1", "N2", "N2-poll", "N3"])
def test_oraculo_aceita_evidencia_finita_coerente(case: str) -> None:
    oracle(calibration(case))


@pytest.mark.parametrize(
    "fault",
    [
        "premature_go",
        "A_for_B",
        "eof_without_collection",
        "fake_returncode",
        "fake_reap",
        "missed_exec",
        "renewal",
        "unknown_dispatch",
        "wrong_worker_guard",
        "missing_raw",
        "missing_call",
        "duplicate_spawn",
        "duplicate_go",
        "post_reap_exec",
        "post_reap_refusal",
        "wrong_committed_identity",
        "missing_durable_bytes",
        "unknown_docker",
        "trailing_stdout",
        "intermediate_stdout",
        "stderr",
    ],
)
def test_oraculo_rejeita_evidencia_finita_falsa(fault: str) -> None:
    case = {
        "eof_without_collection": "N2",
        "wrong_worker_guard": "N3",
        "intermediate_stdout": "N2",
    }.get(fault, "N1")
    with pytest.raises((AssertionError, IndexError, KeyError)):
        oracle(calibration(case, fault))


def test_oraculo_preserva_pendente_sem_inventar_coleta() -> None:
    facts = {"returncode": None, "collected": False, "state": "pending"}
    pending_or_collected(facts)
    with pytest.raises(AssertionError):
        pending_or_collected({**facts, "collected": True})


@pytest.mark.parametrize("fault", ["", "argv", "options", "active", "stopped", "attempt", "now"])
def test_fence_finito_sem_criar_worker(fault: str) -> None:
    state, actual = fence_fixture(fault)
    if fault:
        with pytest.raises(AssertionError):
            launch_policy(state, actual)
    else:
        launch_policy(state, actual)


@pytest.mark.parametrize(
    "fault", ["query", "mismatch", "empty", "expired", "signal_cap", "wait_cap", "wait"]
)
def test_emergencia_fecha_pipes_sem_inventar_coleta(fault: str, monkeypatch: Any) -> None:
    control = CleanupControl(fault)
    lane = control.lane
    lane.child = Child(lane, control.handle)
    lane.child.identity = {} if fault == "empty" else {"pid": 71}
    monkeypatch.setattr(native_support.time, "monotonic", lambda: control.now)
    monkeypatch.setattr(native_support.os, "set_blocking", lambda *args: None)
    with pytest.raises((AssertionError, PermissionError, TimeoutError)):
        emergency(lane)
    assert all(stream.closed for stream in control.streams)
    assert lane.stopped
    assert len(control.signals) == int(fault in {"wait", "wait_cap"})
    assert control.waits == ([0.9] if fault == "wait" else [])
    assert control.rows[-1]["state"] == "unknown"
    assert control.rows[-1]["collected"] is False


@pytest.mark.parametrize("overrun", [False, True])
def test_debito_final_inclui_persistencia(overrun: bool, monkeypatch: Any) -> None:
    control = CleanupControl("debit_overrun" if overrun else "debit")
    control.lane.root = Path("/finite-no-io")
    monkeypatch.setattr(native_support.time, "monotonic", lambda: control.now)
    monkeypatch.setattr(native_support, "persist", control.persist)
    if overrun:
        with pytest.raises(AssertionError):
            final_debit(control.lane)
    else:
        final_debit(control.lane)
    assert control.lane.stopped is overrun
    assert control.rows[0]["observed"] == 29.1
    assert len(control.rows) == (2 if overrun else 1)
