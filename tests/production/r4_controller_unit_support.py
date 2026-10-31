"""Contratos de recuperação com entradas sintéticas; nenhuma imagem real."""

from __future__ import annotations

import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
import r4_controller
from processor_container_support import ENVIRONMENT, FIXED_FLAGS
from processor_gate_unit_evidence import UNIT_IMAGE, UNIT_MARKER, UNIT_RUN, unit_evidence

if TYPE_CHECKING:
    from collections.abc import Iterator

CID, ANON = "a" * 64, "b" * 64
BOOT, PID = "UNIT_FIXTURE_ONLY_BOOT", 42420001
CREATED = "1970-01-01T00:00:01Z"
CHILD = "import time; time.sleep(4)"
REAL_READ, REAL_ITER = Path.read_text, Path.iterdir
REAL_FSYNC, REAL_REPLACE, REAL_UNLINK, REAL_WRITE = os.fsync, os.replace, Path.unlink, os.write


def _write(path: Path, value: Any) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value) + "\n")
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass
class Trial:
    root: Path
    authority: dict[str, Any]
    ledger: dict[str, Any]
    objects: dict[str, Any]
    calls: list[list[str]] = field(default_factory=list)
    signals: list[tuple[int, int]] = field(default_factory=list)
    fault: str = ""
    alive: bool = False
    volume_name: str = ANON
    spawned: list[list[str]] = field(default_factory=list)
    clock: float = 1000.0
    waits: list[tuple[float, float, float]] = field(default_factory=list)
    child_duration: float = 0.25

    def invoke(self, mode: str = "recover", supplied_hash: str | None = None) -> dict[str, Any]:
        _write(self.root / "runtime/ledger.json", self.ledger)
        digest = _write(self.root / "authority.json", self.authority)
        return r4_controller.main(
            [
                mode,
                "--authority",
                str(self.root / "authority.json"),
                "--sha256",
                supplied_hash or digest,
                "--output",
                str(self.root / "supervisor"),
            ]
        )

    def docker(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        prefix = ["/usr/bin/docker", "--config", str(self.root / "recovery-config")]
        assert argv[:5] == [*prefix, "--context", "default"]
        assert kwargs["env"] == {"PATH": "/usr/bin:/bin"}
        assert 0 < kwargs["timeout"] <= 5
        args = argv[5:]
        self.calls.append(args)
        if self.fault == "cleanup-timeout" and args[:1] == ["rm"]:
            self.clock += 5
        if self.fault == "transport":
            return subprocess.CompletedProcess(argv, 1, "", "permission denied")
        if self.fault == "adoption-inspect" and args[:2] == ["container", "inspect"]:
            raise subprocess.TimeoutExpired(argv, 0.01)
        return self._response(argv, args)

    def _response(self, argv: list[str], args: list[str]) -> subprocess.CompletedProcess[str]:
        if args == ["context", "inspect", "default", "--format", "{{json .Endpoints.docker.Host}}"]:
            return subprocess.CompletedProcess(argv, 0, '"unix:///var/run/docker.sock"', "")
        if args[0] in {"container", "volume"} and args[1] == "inspect":
            observed = self.objects.get(args[2])
            if observed is None:
                return subprocess.CompletedProcess(
                    argv, 1, "[]", f"Error: No such {args[0]}: {args[2]}"
                )
            return subprocess.CompletedProcess(argv, 0, json.dumps([observed]), "")
        return self._mutation(argv, args)

    def _mutation(self, argv: list[str], args: list[str]) -> subprocess.CompletedProcess[str]:
        listings = (["ps", "-aq"], ["volume", "ls", "-q"])
        if any(args[: len(prefix)] == prefix for prefix in listings):
            assert len(args) in {4, 5}
            assert args[-2] == "--filter"
            allowed = {f"volume={self.volume_name}", f"label=io.cnesdata.r4.run={UNIT_RUN}"}
            assert args[-1] in allowed
            key = "consumers" if args[-1].startswith("volume=") else "remaining"
            if self.fault == "consumer-query" and key == "consumers":
                return subprocess.CompletedProcess(argv, 1, "", "permission denied")
            known = CID if args[0] == "ps" else self.volume_name
            found = self.objects.get(key, known + "\n" if known in self.objects else "")
            return subprocess.CompletedProcess(argv, 0, found, "")
        assert not self.alive, "mutation_before_process_stop"
        assert args in (["rm", "--force", CID], ["volume", "rm", self.volume_name])
        assert CID not in self.objects if args[:2] == ["volume", "rm"] else True
        history = (self.root / "supervisor/events.jsonl").read_text()
        assert CID in history
        assert self.volume_name in history
        assert CREATED in history
        if args[0] == "rm":
            name = self.objects.get(CID, {}).get("Name", "").removeprefix("/")
            self.objects.pop(CID, None)
            self.objects.pop(name, None)
        else:
            self.objects.pop(self.volume_name, None)
        if self.fault == args[0]:
            raise subprocess.TimeoutExpired(argv, 0.01)
        return subprocess.CompletedProcess(argv, 0, "", "")

    def killpg(self, pgid: int, signum: int) -> None:
        assert pgid == PID, "foreign_group_signal"
        self.signals.append((pgid, signum))
        if signum in {signal.SIGINT, signal.SIGTERM, signal.SIGKILL}:
            self.alive = False

    def spawn(self, argv: list[str], **kwargs: Any) -> VirtualChild:
        worker = [sys.executable, "-I", "-B", "-S", r4_controller.__file__, "probe-worker"]
        worker += ["--authority", str(self.root / "authority.json")]
        assert argv == worker, "blocked_worker_required"
        assert kwargs.get("start_new_session") is True
        assert kwargs.get("env") == {"PATH": "/usr/bin:/bin"}
        assert kwargs.get("stdin") == subprocess.PIPE
        self.spawned.append(argv)
        self.alive = True
        return VirtualChild(self)

    def getpgid(self, pid: int) -> int:
        assert pid == PID, "foreign_process_query"
        if not self.alive:
            raise ProcessLookupError(pid)
        return PID


class ReleasePipe(BytesIO):
    def __init__(self, trial: Trial) -> None:
        super().__init__()
        self.trial, self.released = trial, False

    def write(self, data: Any) -> int:
        path = self.trial.root / "supervisor/events.jsonl"
        history = path.read_text() if path.exists() else ""
        expected = {"pid": PID, "pgid": PID, "start_ticks": "7", "boot_id": BOOT}
        assert any(
            json.loads(r).get("process_identity") == expected for r in history.splitlines()
        ), "worker_release_before_identity"
        self.released = True
        return super().write(data.encode() if isinstance(data, str) else data)


class VirtualChild:
    def __init__(self, trial: Trial) -> None:
        self.trial, self.pid, self.returncode = trial, PID, None
        self.stdin, self.stdout, self.stderr = ReleasePipe(trial), BytesIO(b"READY\n"), BytesIO()
        account = trial.authority["accounting"]
        elapsed = account["elapsed_seconds"] + trial.clock - account["last_monotonic"]
        self.active_deadline = trial.clock + min(600, 900 - 300 - elapsed)
        self.remaining = trial.child_duration

    def poll(self) -> int | None:
        return None if self.trial.alive else 0

    def wait(self, timeout: float | None = None) -> int:
        assert timeout is not None
        assert timeout > 0
        if not self.trial.alive:
            self.returncode = 0
            return 0
        assert self.stdin.released, "worker_without_release_handshake"
        assert timeout <= self.active_deadline - self.trial.clock, "active_wait_exceeds_allowance"
        consumed = min(timeout, self.remaining)
        self.trial.waits.append((timeout, self.trial.clock, consumed))
        self.trial.clock += consumed
        self.remaining -= consumed
        if self.remaining > 0:
            raise subprocess.TimeoutExpired(self.trial.spawned[-1], timeout)
        self.trial.alive = False
        self.returncode = 0
        return 0


def _observed(name: str) -> dict[str, Any]:
    mount = {
        "Type": "volume",
        "Name": ANON,
        "Destination": "/tmp",  # noqa: S108
        "RW": True,
        "Source": f"/var/lib/docker/volumes/{ANON}/_data",
    }
    labels = {"io.cnesdata.r4.run": UNIT_RUN, "io.cnesdata.r4.phase": "green"}
    return {
        "Id": CID,
        "Name": "/" + name,
        "Created": CREATED,
        "Image": UNIT_IMAGE,
        "Config": {"Image": UNIT_IMAGE, "Labels": labels},
        "Mounts": [mount],
    }


def _inputs(root: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    env = unit_evidence(root / "unit-fixture-only")
    runtime = root / "runtime"
    runtime.mkdir()
    config = runtime / "docker-config"
    config.mkdir()
    (config / "config.json").write_text("{}\n")
    (root / "recovery-config").mkdir()
    (root / "recovery-config/config.json").write_text("{}\n")
    (root / "supervisor").mkdir()
    name = f"cnes-r4-{UNIT_RUN}-green-c0"
    row = {
        "name": name,
        "id": CID,
        "inspect": _observed(name),
        "deadline": 1020,
        "cidfile": str(runtime / (name + ".cid")),
    }
    Path(row["cidfile"]).write_text(CID + "\n")
    ledger = {
        "run_id": UNIT_RUN,
        "phase": "green",
        "image_id": UNIT_IMAGE,
        "build_json_sha256": env["CNES_PROCESSOR_BUILD_SHA256"],
        "probe_sha256": hashlib.sha256(
            Path(__file__).with_name("processor_container_probe.py").read_bytes()
        ).hexdigest(),
        "containers": [row],
        "volumes": {ANON: {"kind": "anonymous", "parent": CID, "created": CREATED}},
        "commands": [],
        "docker_config": {
            "path": str(config),
            "owner": UNIT_RUN,
            "contents_sha256": hashlib.sha256(b"{}\n").hexdigest(),
        },
    }
    _write(runtime / "ledger.json", ledger)
    (runtime / "docker-commands.jsonl").write_text("")
    return env, ledger


def _authority(root: Path, env: dict[str, Any]) -> dict[str, Any]:
    return {
        "schema_version": "cnesdata.r4.controller.v1",
        "unit_fixture": UNIT_MARKER,
        "run_id": UNIT_RUN,
        "phase": "green",
        "image_id": UNIT_IMAGE,
        "build": {
            "path": env["CNES_PROCESSOR_IMAGE_EVIDENCE"],
            "sha256": env["CNES_PROCESSOR_BUILD_SHA256"],
        },
        "paths": {
            "runtime": str(root / "runtime"),
            "ledger": str(root / "runtime/ledger.json"),
            "journal": str(root / "runtime/docker-commands.jsonl"),
            "recovery_config": str(root / "recovery-config"),
        },
        "accounting": {
            "boot_id": BOOT,
            "last_monotonic": 1000,
            "elapsed_seconds": 20,
            "container_ids": [CID],
            "id_deadlines": {CID: 1020},
        },
        "process": {"pid": PID, "pgid": PID, "boot_id": BOOT, "start_ticks": "7", "stopped": True},
        "child": {
            "argv": [sys.executable, "-I", "-B", "-S", "-c", CHILD],
            "env": {"PATH": "/usr/bin:/bin"},
        },
        "frozen_files": {
            name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
            for name in (
                "processor_container_support.py",
                "processor_container_evidence.py",
                "r4_controller.py",
            )
        },
    }


def _forbid(*args: Any, **kwargs: Any) -> Any:
    raise AssertionError(f"unreleased_external_operation={args!r},{kwargs!r}")


@dataclass
class ProcRouter:
    trial: Trial
    owned: dict[int, str] = field(default_factory=dict)

    def read(self, path: Path, *args: Any, **kwargs: Any) -> str:
        if path == Path("/proc/sys/kernel/random/boot_id"):
            return REAL_READ(path) if self.owned else BOOT
        if str(path).startswith("/proc/"):
            if self.owned:
                assert path in {Path(f"/proc/{pid}/stat") for pid in self.owned}
                return REAL_READ(path)
            assert path == Path(f"/proc/{PID}/stat")
            if not self.trial.alive:
                raise FileNotFoundError(path)
            return f"{PID} (unit-fixture-only) " + " ".join(
                ["S", "1", str(PID), str(PID), *(["0"] * 15), "7"]
            )
        return REAL_READ(path, *args, **kwargs)

    def iterdir(self, path: Path) -> Iterator[Path]:
        if path == Path("/proc"):
            pids = self.owned if self.owned else ({PID: "7"} if self.trial.alive else {})
            return iter(Path(f"/proc/{pid}") for pid in pids if self.present(pid))
        return REAL_ITER(path)

    def present(self, pid: int) -> bool:
        if not self.owned:
            return self.trial.alive
        try:
            REAL_READ(Path(f"/proc/{pid}/stat"))
        except FileNotFoundError:
            return False
        return True


def _route_proc(router: ProcRouter, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Path, "read_text", lambda path, *a, **kw: router.read(path, *a, **kw))
    monkeypatch.setattr(Path, "iterdir", lambda path: router.iterdir(path))


@pytest.fixture
def trial(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Trial:
    env, ledger = _inputs(tmp_path)
    observed = json.loads(json.dumps(ledger["containers"][0]["inspect"]))
    name = ledger["containers"][0]["name"]
    objects = {
        CID: observed,
        name: observed,
        ANON: {"Name": ANON, "CreatedAt": CREATED, "Labels": {}},
    }
    result = Trial(tmp_path, _authority(tmp_path, env), ledger, objects)
    monkeypatch.setattr(subprocess, "run", result.docker)
    monkeypatch.setattr(subprocess, "Popen", result.spawn)
    monkeypatch.setattr(os, "kill", _forbid)
    monkeypatch.setattr(os, "killpg", result.killpg)
    monkeypatch.setattr(os, "getpgid", result.getpgid)
    monkeypatch.setattr(time, "monotonic", lambda: result.clock)
    _route_proc(ProcRouter(result), monkeypatch)
    return result


def assert_held(trial: Trial, result: dict[str, Any]) -> None:
    assert result.get("status") == "HELD"
    assert not any(args[:1] == ["rm"] or args[:2] == ["volume", "rm"] for args in trial.calls)
    assert trial.objects[ANON]["CreatedAt"] == CREATED


def assert_configs_absent(trial: Trial) -> None:
    paths = (
        Path(trial.ledger["docker_config"]["path"]),
        Path(trial.authority["paths"]["recovery_config"]),
    )
    for path in paths:
        assert not path.exists(), f"config_still_present={path}"
        assert not path.is_symlink(), f"config_still_present={path}"


@dataclass
class DurableFault:
    root: Path
    boundary: str
    hits: int = 0

    def owned(self, value: str | Path | int) -> Path:
        target = os.readlink(f"/proc/self/fd/{value}") if isinstance(value, int) else value
        path = Path(target).resolve()
        assert path.is_relative_to(self.root.resolve()), "foreign_io_target"
        return path

    def fsync(self, fd: int) -> None:
        kind = "dir-fsync" if self.owned(fd).is_dir() else "file-fsync"
        if self.boundary in {"fsync", kind}:
            raise OSError("UNIT_FIXTURE_ONLY_fsync_interrupted")
        REAL_FSYNC(fd)
        if self.boundary in {"fsync-after", kind + "-after"}:
            raise OSError("UNIT_FIXTURE_ONLY_fsync_after")

    def replace(self, source: Any, target: Any, **kwargs: Any) -> None:
        self.owned(source)
        self.owned(target)
        assert not kwargs, "unreviewed_dir_fd"
        if self.boundary == "replace":
            raise OSError("UNIT_FIXTURE_ONLY_replace_interrupted")
        REAL_REPLACE(source, target)
        if self.boundary == "replace-after":
            raise OSError("UNIT_FIXTURE_ONLY_replace_after")

    def unlink(self, path: Path, **kwargs: Any) -> None:
        self.owned(path)
        if self.boundary == "unlink":
            raise OSError("UNIT_FIXTURE_ONLY_removal_interrupted")
        REAL_UNLINK(path, **kwargs)
        if self.boundary == "unlink-after":
            raise OSError("UNIT_FIXTURE_ONLY_unlink_after")

    def write(self, fd: int, payload: bytes) -> int:
        self.owned(fd)
        if self.boundary == "short-write" and not self.hits:
            self.hits += 1
            return REAL_WRITE(fd, payload[:1])
        return REAL_WRITE(fd, payload)


@contextmanager
def io_fault(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> Iterator[DurableFault]:
    fault = DurableFault(trial.root, boundary)
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fault.fsync)
        patch.setattr(os, "replace", fault.replace)
        patch.setattr(Path, "unlink", lambda path, **kw: fault.unlink(path, **kw))
        patch.setattr(os, "write", fault.write)
        yield fault


def _argv(trial: Trial, arguments: list[str]) -> list[str]:
    prefix = ["/usr/bin/docker", "--config", str(trial.root / "runtime/docker-config")]
    return [*prefix, "--context", "default", *arguments]


def _create_intent(trial: Trial) -> dict[str, Any]:
    row = trial.ledger["containers"][0]
    arguments = ["create", "--name", row["name"], "--cidfile", row["cidfile"], *FIXED_FLAGS]
    arguments += ["--label", f"io.cnesdata.r4.run={UNIT_RUN}", "--label"]
    arguments += ["io.cnesdata.r4.phase=green", "--read-only"]
    for key, value in {**ENVIRONMENT, "CNES_R4_RUN_TOKEN": UNIT_RUN}.items():
        arguments.extend(["--env", f"{key}={value}"])
    probe = Path(__file__).with_name("processor_container_probe.py").read_text()
    arguments.extend([UNIT_IMAGE, "-I", "-B", "-c", probe])
    reply = {"argv": _argv(trial, arguments), "code": 0, "stdout": CID + "\n", "stderr": ""}
    journal = [{"event": "started", "argv": reply["argv"]}, {"event": "finished", **reply}]
    (trial.root / "runtime/docker-commands.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in journal)
    )
    return reply
