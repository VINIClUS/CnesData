"""Fronteiras reais e evidência limitada ao filho próprio da rodada nativa."""

from __future__ import annotations

import hashlib
import json
import os
import select
import signal
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from r4_controller_native_worker_oracle import (
    durable,
)
from r4_controller_native_worker_oracle import (
    serialize as canonical,
)
from r4_controller_native_worker_oracle import (
    sha as digest,
)
from r4_controller_unit_support import ANON, CID, CREATED, PID, Trial, _authority, _inputs

BOOT = Path("/proc/sys/kernel/random/boot_id")
RECIPE = [sys.executable, "-I", "-B", "-S", "-c", "import time; time.sleep(4)"]


def persist(path: Path, value: Any) -> None:
    with path.open("wb") as stream:
        stream.write(canonical(value) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def physical(path: Path) -> dict[str, Any]:
    if not path.exists():
        assert not path.is_symlink()
        return {"path": str(path), "absent": True}
    expected = path.lstat()
    assert stat.S_ISREG(expected.st_mode)
    assert expected.st_size <= 8388608
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        current = os.fstat(fd)
        assert (current.st_dev, current.st_ino) == (expected.st_dev, expected.st_ino)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(8388609)
        assert len(raw) <= 8388608
        assert os.fstat(fd).st_mtime_ns == current.st_mtime_ns
    finally:
        os.close(fd)
    return {
        "path": str(path),
        "device": current.st_dev,
        "inode": current.st_ino,
        "mode": current.st_mode,
        "raw_hex": raw.hex(),
        "sha256": digest(raw),
    }


def tool_binding(path: Path) -> dict[str, Any]:
    expected = path.lstat()
    assert stat.S_ISREG(expected.st_mode)
    assert expected.st_size <= 134217728
    value = hashlib.sha256()
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        actual = os.fstat(fd)
        assert (actual.st_dev, actual.st_ino) == (expected.st_dev, expected.st_ino)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            for chunk in iter(lambda: stream.read(1048576), b""):
                value.update(chunk)
        assert os.fstat(fd).st_mtime_ns == actual.st_mtime_ns
    finally:
        os.close(fd)
    return {
        "path": str(path),
        "sha256": value.hexdigest(),
        "bytes": actual.st_size,
        "device": actual.st_dev,
        "inode": actual.st_ino,
    }


def make_trial(root: Path) -> Trial:
    root.mkdir()
    env, ledger = _inputs(root)
    authority = _authority(root, env)
    now, boot = time.monotonic(), BOOT.read_text().strip()
    authority["accounting"].update(boot_id=boot, last_monotonic=now, id_deadlines={CID: now + 20})
    authority["process"]["boot_id"] = boot
    ledger["containers"][0]["deadline"] = now + 20
    row = ledger["containers"][0]
    objects = {
        CID: row["inspect"],
        row["name"]: row["inspect"],
        ANON: {"Name": ANON, "CreatedAt": CREATED, "Labels": {}},
    }
    return Trial(root, authority, ledger, objects)


def fixture_files(trial: Trial) -> list[dict[str, Any]]:
    paths = [
        trial.root / "authority.json",
        trial.root / "runtime/ledger.json",
        Path(trial.authority["build"]["path"]),
        trial.root / "runtime/docker-config/config.json",
        trial.root / "recovery-config/config.json",
    ]
    paths += [
        trial.root / "supervisor" / name
        for name in ("checkpoint.json", "events.jsonl", "docker-commands.jsonl")
    ]
    return [physical(path) for path in paths]


def prepare(trial: Trial) -> str:
    persist(trial.root / "runtime/ledger.json", trial.ledger)
    persist(trial.root / "authority.json", trial.authority)
    return digest((trial.root / "authority.json").read_bytes())


def binding(trial: Trial) -> dict[str, Any]:
    directory = (trial.root / "supervisor").lstat()
    return {
        "authority_sha256": digest((trial.root / "authority.json").read_bytes()),
        "directory": [directory.st_dev, directory.st_ino],
    }


def seed_worker(trial: Trial) -> None:
    prepare(trial)
    persist(trial.root / "supervisor/checkpoint.json", {"binding": binding(trial)})


def committed(trial: Trial, record: dict[str, Any]) -> dict[str, Any]:
    proof = {
        "authority_file": physical(trial.root / "authority.json"),
        "files": [
            physical(trial.root / "supervisor" / name)
            for name in ("events.jsonl", "checkpoint.json")
        ],
        "record": record,
        "output_identity": binding(trial)["directory"],
    }
    proof["checkpoint"] = json.loads(bytes.fromhex(proof["files"][1]["raw_hex"]))
    checkpoint = durable(proof, record)
    assert checkpoint["snapshot"]["launch"]["active_deadline"] > time.monotonic()
    return proof


def invalid_head(trial: Trial, record: dict[str, Any]) -> dict[str, Any]:
    account = dict(trial.authority["accounting"])
    now = time.monotonic()
    account["elapsed_seconds"] += now - account["last_monotonic"]
    account["last_monotonic"] = now
    snapshot = {
        "process_record": {**record, "stopped": False},
        "launch": {"argv": RECIPE, "active_deadline": now + 10},
    }
    authority_sha = binding(trial)["authority_sha256"]
    row = {
        "sequence": 1,
        "previous_hash": "0" * 64,
        "kind": "process_identity",
        "operation_id": authority_sha + ":1",
        "authority_sha256": authority_sha,
        "process_identity": record,
        "payload": {"process_identity": record, "argv": RECIPE},
        "snapshot": snapshot,
        "accounting": account,
    }
    row["hash"] = digest(canonical(row))
    checkpoint = {
        "schema_version": "cnesdata.r4.checkpoint.v1",
        "binding": binding(trial),
        "sequence": 1,
        "head": row["hash"],
        "snapshot": snapshot,
        "accounting": account,
    }
    persist(trial.root / "supervisor/events.jsonl", row)
    persist(trial.root / "supervisor/checkpoint.json", checkpoint)
    proof = committed(trial, record)
    checkpoint["head"] = "f" * 64
    assert checkpoint["head"] != row["hash"]
    persist(trial.root / "supervisor/checkpoint.json", checkpoint)
    return {
        "valid_before": proof,
        "invalid_after": physical(trial.root / "supervisor/checkpoint.json"),
    }


class Proc:
    def __init__(self, lane: Any) -> None:
        self.lane = lane
        self.read_bytes, self.read_text, self.iterdir = (
            Path.read_bytes,
            Path.read_text,
            Path.iterdir,
        )
        self.getpgid, self.getsid, self.waitpid = os.getpgid, os.getsid, os.waitpid
        self.fsync = os.fsync
        self.boot = self.read_text(BOOT).strip()
        self.injected = False

    def sync(self, fd: int) -> None:
        identity = os.fstat(fd)
        self.fsync(fd)
        if self.lane.record_io:
            self.lane.emit(
                "fsync", fd=fd, device=identity.st_dev, inode=identity.st_ino, mode=identity.st_mode
            )

    def query(self, pid: int) -> dict[str, Any]:
        assert self.lane.child is not None
        assert pid == self.lane.child.pid
        raw = self.read_bytes(Path(f"/proc/{pid}/stat"))
        fields = raw.rsplit(b")", 1)[-1].split()
        assert raw.split(b"(", 1)[0].strip() == str(pid).encode()
        pgid, sid = self.getpgid(pid), self.getsid(pid)
        assert pgid == int(fields[2]) == pid
        assert sid == int(fields[3]) == pid
        boot_raw = self.read_text(BOOT)
        assert boot_raw.strip() == self.boot
        record = {
            "pid": pid,
            "pgid": pgid,
            "start_ticks": fields[19].decode(),
            "boot_id": self.boot,
        }
        cmdline = self.read_bytes(Path(f"/proc/{pid}/cmdline"))
        self.lane.emit(
            "proc",
            record=record,
            sid=sid,
            raw_hex=raw.hex(),
            cmdline_hex=cmdline.hex(),
            boot_raw_hex=boot_raw.encode().hex(),
        )
        return {"record": record, "cmdline": cmdline}

    def read(self, path: Path, *args: Any, **kwargs: Any) -> str:
        if path == BOOT or not str(path).startswith("/proc/"):
            return self.read_text(path, *args, **kwargs)
        if path == Path(f"/proc/{PID}/stat"):
            self.lane.emit("synthetic_A_absent", pid=PID)
            raise FileNotFoundError(path)
        assert self.lane.child is not None
        assert path == Path(f"/proc/{self.lane.child.pid}/stat")
        if self.lane.case == "N2" and not self.injected:
            self.injected = True
            self.lane.child.ready()
            self.lane.emit("external_stat_fault", path=str(path), error="PermissionError")
            raise PermissionError("declared_first_owned_stat_fault")
        raw = self.read_text(path, *args, **kwargs)
        self.lane.emit("sut_stat", pid=self.lane.child.pid, raw_hex=raw.encode().hex())
        return raw

    def directories(self, path: Path) -> Any:
        if path != Path("/proc"):
            return self.iterdir(path)
        child = self.lane.child
        return iter([] if child is None else [Path(f"/proc/{child.pid}")])

    def group(self, pid: int) -> int:
        assert self.lane.child is not None
        assert pid == self.lane.child.pid
        result = self.getpgid(pid)
        self.lane.emit("getpgid", pid=pid, result=result)
        return result

    def reap(self, pid: int, options: int) -> tuple[int, int]:
        if pid == PID:
            self.lane.emit("synthetic_A_waitpid", pid=pid, options=options)
            raise ChildProcessError("synthetic_A_absent")
        if self.lane.child is None:
            assert self.lane.creating
            assert options == 0
            self.lane.emit("constructor_error_collection", pid=pid, options=options)
        else:
            assert pid == self.lane.child.pid
        self.lane.emit("waitpid_call", pid=pid, options=options)
        try:
            result = self.waitpid(pid, options)
        except ChildProcessError:
            self.lane.emit("waitpid_echild", pid=pid)
            raise
        self.lane.emit("waitpid_result", pid=pid, result=list(result))
        return result


class Pipe:
    def __init__(self, lane: Any, stream: Any, name: str) -> None:
        self.lane, self.stream, self.name = lane, stream, name
        self.raw = bytearray()

    def fileno(self) -> int:
        return self.stream.fileno()

    def read(self, size: int = 65537) -> Any:
        raw = self.stream.read(min(size, 65537))
        if raw is not None:
            available = 65536 - len(self.raw)
            self.raw.extend(raw[:available])
            self.lane.emit(
                "pipe_read",
                pipe=self.name,
                raw_hex=raw[:available].hex(),
                actual_count=len(raw),
                truncated=len(raw) > available,
            )
            assert len(raw) <= available, "pipe_overflow"
        return raw

    def readline(self, size: int) -> bytes:
        raw = self.stream.readline(size)
        self.raw.extend(raw)
        self.lane.emit("pipe_line", pipe=self.name, raw_hex=raw.hex())
        assert len(self.raw) <= 65536
        return raw

    def write(self, raw: bytes) -> int:
        assert self.name == "stdin"
        assert raw == b"GO\n"
        self.lane.before_go()
        result = self.stream.write(raw)
        self.lane.emit("go_write", raw_hex=raw.hex(), count=result)
        assert result == len(raw)
        return result

    def flush(self) -> None:
        self.stream.flush()
        self.lane.emit("go_flush")
        assert time.monotonic() <= self.lane.started + 0.5, "ready_go_miss"

    def close(self) -> None:
        if self.stream.closed:
            return
        try:
            if self.name != "stdin":
                os.set_blocking(self.fileno(), False)
                self.read()
        finally:
            self.stream.close()
            self.lane.emit("pipe_close", pipe=self.name)


class Child:
    def __init__(self, lane: Any, handle: Any) -> None:
        self.lane, self.handle, self.pid = lane, handle, handle.pid
        self.stdin = Pipe(lane, handle.stdin, "stdin")
        self.stdout = Pipe(lane, handle.stdout, "stdout")
        self.stderr = Pipe(lane, handle.stderr, "stderr")
        self.identity: dict[str, Any] = {}

    @property
    def returncode(self) -> Any:
        return self.handle.returncode

    def ready(self) -> None:
        remaining = self.lane.started + 0.5 - time.monotonic()
        assert remaining > 0
        assert select.select([self.stdout.fileno()], [], [], remaining)[0]
        assert self.stdout.readline(7) == b"READY\n"
        assert time.monotonic() <= self.lane.started + 0.5

    def poll(self) -> Any:
        self.lane.emit("poll_call", pid=self.pid)
        value = self.handle.poll()
        self.lane.emit("poll", pid=self.pid, result=value, returncode=self.returncode)
        return value

    def wait(self, timeout: float | None = None) -> int:
        assert timeout is not None
        assert timeout > 0
        deadline = min(time.monotonic() + timeout, self.lane.started + 4.5, self.lane.begin + 30)
        self.lane.emit("wait_call", pid=self.pid, requested=timeout, deadline=deadline)
        while True:
            self.lane.observe_exec()
            remaining = deadline - time.monotonic()
            assert remaining > 0, "soft_cleanup_due"
            self.lane.emit("wait_attempt", pid=self.pid, timeout=min(0.01, remaining))
            try:
                value = self.handle.wait(timeout=min(0.01, remaining))
            except subprocess.TimeoutExpired:
                self.lane.emit("wait_timeout", pid=self.pid, remaining=remaining)
                continue
            self.lane.emit("wait_result", pid=self.pid, result=value, returncode=self.returncode)
            return value

    def close(self) -> None:
        try:
            self.stdin.close()
        finally:
            try:
                self.stdout.close()
            finally:
                self.stderr.close()


def emergency(lane: Any) -> None:
    child = lane.child
    if child is None:
        return
    lane.stopped = True
    collected = False
    deadline = min(lane.started + 5, lane.begin + 30)
    try:
        if child.handle.returncode is not None:
            return
        lane.emit("intervention", pid=child.pid)
        current = lane.proc.query(child.pid)["record"]
        assert child.identity
        assert current == child.identity
        lane.emit("cleanup_signal_intent", pid=child.pid, signal=signal.SIGKILL, record=current)
        assert time.monotonic() < deadline
        lane.real_signal(child.pid, signal.SIGKILL)
        lane.emit("cleanup_signal", pid=child.pid, signal=signal.SIGKILL, record=current)
        remaining = deadline - time.monotonic()
        assert remaining > 0
        lane.emit("cleanup_wait_intent", pid=child.pid, deadline=deadline)
        remaining = deadline - time.monotonic()
        assert remaining > 0
        child.handle.wait(timeout=remaining)
        collected = True
        lane.emit("cleanup_wait", pid=child.pid, returncode=child.returncode, timeout=remaining)
    finally:
        try:
            child.close()
        finally:
            lane.emit(
                "cleanup_collection",
                pid=child.pid,
                collected=collected,
                returncode=child.returncode,
                state="collected" if collected else "unknown",
            )
    assert time.monotonic() <= deadline


def final_debit(lane: Any) -> None:
    observed = time.monotonic()
    persist(
        lane.root / "final-debit.json",
        {
            "begin": lane.begin,
            "observed": observed,
            "elapsed": observed - lane.begin,
            "after_sources_persisted_and_read_back": True,
        },
    )
    ended = time.monotonic()
    if ended > lane.begin + 30:
        lane.stopped = True
        persist(lane.root / "lane-overrun.json", {"end": ended, "elapsed": ended - lane.begin})
    assert ended <= lane.begin + 30


def source_bindings() -> list[dict[str, Any]]:
    packet = Path(__file__).resolve().parents[3]
    approved = json.loads((packet / "committed-source-bindings.json").read_bytes())
    result = []
    for row in approved:
        source = physical(packet / "source" / row["path"])
        assert source["sha256"] == row["sha256"]
        result.append(source)
    result.extend(
        physical(Path(__file__).with_name(name))
        for name in (
            "test_r4_controller_native_worker.py",
            "r4_controller_native_worker_support.py",
            "r4_controller_native_worker_oracle.py",
            "r4_controller_native_worker_calibration.py",
        )
    )
    interpreter = tool_binding(Path(sys.executable).resolve())
    tools = json.loads((packet / "tool-bindings-before.json").read_bytes())
    pinned = next(row for row in tools if row["path"].endswith("native-venv/bin/python"))
    assert sys.executable == pinned["path"]
    assert interpreter["path"] == pinned["resolved"]
    assert interpreter["sha256"] == pinned["sha256"]
    result.append(interpreter)
    return result
