"""Calibrações independentes das fronteiras e atribuição terminal de recuperação."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import sys
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import r4_controller
import r4_controller_native_worker_oracle as native_oracle
from r4_controller_native_worker_calibration import calibration
from r4_controller_unit_support import (
    ANON,
    BOOT,
    CID,
    PID,
    Trial,
    VirtualChild,
    _create_intent,
    assert_configs_absent,
    trial,
)

__all__ = ["trial"]


def _spawn(trial: Trial) -> VirtualChild:
    worker = [sys.executable, "-I", "-B", "-S", str(Path(__file__).with_name("r4_controller.py"))]
    worker += ["probe-worker", "--authority", str(trial.root / "authority.json")]
    return trial.spawn(
        worker, start_new_session=True, env={"PATH": "/usr/bin:/bin"}, stdin=subprocess.PIPE
    )


def _release(trial: Trial, child: VirtualChild) -> None:
    identity = {"pid": PID, "pgid": PID, "start_ticks": "7", "boot_id": BOOT}
    with (trial.root / "supervisor/events.jsonl").open("w") as handle:
        handle.write(json.dumps({"process_identity": identity}) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    child.stdin.write(b"GO\n")


def _assert_process_absent() -> None:
    assert list(Path("/proc").iterdir()) == []
    with pytest.raises(FileNotFoundError):
        Path(f"/proc/{PID}/stat").read_text()
    with pytest.raises(ProcessLookupError):
        os.getpgid(PID)


def test_recupera_cidfile_ausente_com_terminal_unico(trial: Trial) -> None:
    row = trial.ledger["containers"][0]
    trial.ledger["commands"] = [_create_intent(trial)]
    Path(row["cidfile"]).unlink()
    row.pop("id")
    row.pop("inspect")
    result = trial.invoke()
    assert result.get("status") == "CLOSED", "terminal_cid_adoption_capability_missing"
    assert CID not in trial.objects
    assert ANON not in trial.objects
    assert_configs_absent(trial)


def test_router_rejeita_execucao_direta_do_filho(trial: Trial) -> None:
    with pytest.raises(AssertionError, match="blocked_worker_required"):
        trial.spawn(
            trial.authority["child"]["argv"],
            start_new_session=True,
            env={"PATH": "/usr/bin:/bin"},
            stdin=subprocess.PIPE,
        )
    assert not trial.spawned
    assert not trial.alive
    child = _spawn(trial)
    assert child.pid == PID
    assert trial.alive
    assert not child.stdin.released
    assert len(trial.spawned) == 1


def test_router_rejeita_liberacao_antes_da_identidade(trial: Trial) -> None:
    child = _spawn(trial)
    with pytest.raises(AssertionError, match="worker_release_before_identity"):
        child.stdin.write(b"GO\n")
    assert not child.stdin.released
    assert child.stdin.getvalue() == b""
    _release(trial, child)
    assert child.stdin.released
    assert child.stdin.getvalue() == b"GO\n"


def test_router_impoe_espera_restante_e_debita_relogio(trial: Trial) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = 599
    reported = {"child_allowance_seconds": 1}
    child = _spawn(trial)
    _release(trial, child)
    initial = trial.clock
    assert reported["child_allowance_seconds"] == 1
    with pytest.raises(AssertionError, match="active_wait_exceeds_allowance"):
        child.wait(timeout=600)
    assert trial.clock == initial
    assert trial.waits == []
    assert trial.alive
    with pytest.raises(subprocess.TimeoutExpired):
        child.wait(timeout=0.125)
    assert trial.clock - initial == 0.125
    assert trial.alive
    assert child.wait(timeout=0.125) == 0
    assert trial.clock - initial == 0.25
    assert trial.waits == [(0.125, initial, 0.125), (0.125, initial + 0.125, 0.125)]
    assert not trial.alive
    assert child.poll() == 0
    assert child.wait(timeout=1) == 0
    assert trial.clock - initial == 0.25
    assert len(trial.waits) == 2


def test_oraculo_observa_ambos_configs_inclusive_symlink(trial: Trial) -> None:
    paths = (
        Path(trial.ledger["docker_config"]["path"]),
        Path(trial.authority["paths"]["recovery_config"]),
    )
    for path in paths:
        (path / "config.json").unlink()
        path.rmdir()
    assert_configs_absent(trial)
    for path in paths:
        path.mkdir()
        with pytest.raises(AssertionError, match="config_still_present"):
            assert_configs_absent(trial)
        path.rmdir()
        assert_configs_absent(trial)
        path.symlink_to(trial.root / "missing-config-target")
        assert path.is_symlink()
        assert not path.exists()
        with pytest.raises(AssertionError, match="config_still_present"):
            assert_configs_absent(trial)
        path.unlink()
        assert_configs_absent(trial)


def test_router_proc_reflete_ciclo_de_vida(trial: Trial) -> None:
    _assert_process_absent()
    child = _spawn(trial)
    assert list(Path("/proc").iterdir()) == [Path(f"/proc/{PID}")]
    fields = Path(f"/proc/{PID}/stat").read_text().rsplit(")", 1)[1].split()
    assert fields[0] == "S"
    assert fields[2] == str(PID)
    assert fields[19] == "7"
    assert os.getpgid(PID) == PID
    _release(trial, child)
    assert child.wait(timeout=1) == 0
    _assert_process_absent()


class _ExecCaptured(BaseException):
    pass


def _encode(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


class StartupPorts:
    """Captura fronteiras públicas sem criar processos ou consultar PIDs reais."""

    def __init__(self, trial: Trial, patch: pytest.MonkeyPatch) -> None:
        self.trial = trial
        self.records: list[dict[str, Any]] = []
        self.child: VirtualChild | None = None
        for name in (
            "fork",
            "forkpty",
            "posix_spawn",
            "posix_spawnp",
            "system",
            "wait",
            "execv",
            "execvp",
            "execvpe",
            "execl",
            "execlp",
            "execlpe",
            "getsid",
        ):
            patch.setattr(os, name, self.deny, raising=False)
        patch.setattr(socket, "socket", self.deny)
        patch.setattr(os, "execve", self.execute)
        patch.setattr(os, "getpid", lambda: PID)
        patch.setattr(os, "waitpid", self.waitpid)
        patch.setattr(subprocess, "Popen", self.spawn)

    def record(self, kind: str, value: Any) -> None:
        """Persiste observações reais antes das asserções de isolamento."""
        self.records.append({"kind": kind, "value": value})
        (self.trial.root / "startup-trace.json").write_bytes(_encode(self.records) + b"\n")

    def deny(self, *args: Any, **kwargs: Any) -> Any:
        """Rejeita operações sem delegação a qualquer fronteira real."""
        self.record("denied", {"args": repr(args), "kwargs": repr(kwargs)})
        raise AssertionError("startup_unreleased_external_operation")

    def spawn(self, argv: list[str], **options: Any) -> VirtualChild:
        """Returns: filho virtual após registrar o pedido público integral."""
        self.record("popen", {"argv": argv, "options": options})
        suffix = [r4_controller.__file__, "probe-worker", "--authority"]
        suffix += [str(self.trial.root / "authority.json")]
        assert argv in (
            [sys.executable, "-I", "-B", *suffix],
            [sys.executable, "-I", "-B", "-S", *suffix],
        )
        assert options == {
            "start_new_session": True,
            "env": {"PATH": "/usr/bin:/bin"},
            "stdin": -1,
            "stdout": -1,
            "stderr": -1,
        }
        self.trial.spawned.append(argv)
        self.trial.alive = True
        self.child = VirtualChild(self.trial)
        return self.child

    def waitpid(self, pid: int, flags: int) -> tuple[int, int]:
        """Returns: ausência sintética sem consultar filhos reais."""
        self.record("waitpid", {"pid": pid, "flags": flags})
        assert pid == PID
        assert flags == os.WNOHANG
        raise ChildProcessError("finite_nonchild")

    def execute(self, path: str, argv: list[str], env: dict[str, str]) -> None:
        """Captura exec e seus pré-requisitos duráveis sem executar o programa."""
        root = self.trial.root
        self.record(
            "execve",
            {
                "path": path,
                "argv": argv,
                "env": env,
                "authority": (root / "authority.json").read_text(),
                "checkpoint": (root / "supervisor/checkpoint.json").read_text(),
                "events": (root / "supervisor/events.jsonl").read_text(),
            },
        )
        raise _ExecCaptured

    def observed(self, kind: str) -> list[Any]:
        """Returns: entradas capturadas da fronteira indicada."""
        return [row["value"] for row in self.records if row["kind"] == kind]


@pytest.fixture
def startup_ports(trial: Trial, monkeypatch: pytest.MonkeyPatch) -> StartupPorts:
    return StartupPorts(trial, monkeypatch)


def _worker_input(ports: StartupPorts, argv: list[str]) -> None:
    trial = ports.trial
    trial.authority["child"] = {"argv": argv, "env": {"PATH": "/usr/bin:/bin"}}
    raw = _encode(trial.authority) + b"\n"
    (trial.root / "authority.json").write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    identity = {"pid": PID, "pgid": PID, "boot_id": BOOT, "start_ticks": "7"}
    snapshot = {
        "process_record": {**identity, "stopped": False},
        "launch": {"argv": argv, "active_deadline": 1580},
    }
    row = {
        "sequence": 1,
        "previous_hash": "0" * 64,
        "kind": "process_identity",
        "authority_sha256": digest,
        "operation_id": digest + ":1",
        "process_identity": identity,
        "payload": {"process_identity": identity, "argv": argv},
        "snapshot": snapshot,
        "accounting": trial.authority["accounting"],
    }
    row["hash"] = hashlib.sha256(_encode(row)).hexdigest()
    output = trial.root / "supervisor"
    inode = output.stat()
    checkpoint = {
        "schema_version": "cnesdata.r4.checkpoint.v1",
        "binding": {"authority_sha256": digest, "directory": [inode.st_dev, inode.st_ino]},
        "sequence": 1,
        "head": row["hash"],
        "snapshot": snapshot,
        "accounting": trial.authority["accounting"],
    }
    for name, value in (("events.jsonl", row), ("checkpoint.json", checkpoint)):
        with (output / name).open("wb") as stream:
            stream.write(_encode(value) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
    descriptor = os.open(output, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    trial.alive = True
    ports.record(
        "worker_input", {"authority": trial.authority, "event": row, "checkpoint": checkpoint}
    )


def _invoke_worker(ports: StartupPorts, patch: pytest.MonkeyPatch) -> dict[str, Any]:
    patch.setattr(sys, "stdin", SimpleNamespace(buffer=BytesIO(b"GO\n")))
    patch.setattr(
        sys, "stdout", SimpleNamespace(write=lambda value: len(value), flush=lambda: None)
    )
    try:
        result = r4_controller.main(
            ["probe-worker", "--authority", str(ports.trial.root / "authority.json")]
        )
    except _ExecCaptured:
        result = {"captured_exec": True}
    ports.record("worker_return", result)
    return result


def test_supervisor_solicita_worker_sem_site(startup_ports: StartupPorts) -> None:
    ports = startup_ports
    result = ports.trial.invoke("supervise")
    ports.record("supervisor_return", result)
    assert result["status"] == "CLOSED", result
    assert len(ports.observed("popen")) == 1
    assert ports.child is not None
    assert ports.child.stdin.released
    assert result["child_allowance_seconds"] == 580
    assert ports.trial.waits == [(580, 1000.0, 0.25)]
    assert ports.observed("execve") == []
    requested = ports.observed("popen")[0]
    assert requested["argv"] == [
        sys.executable,
        "-I",
        "-B",
        "-S",
        r4_controller.__file__,
        "probe-worker",
        "--authority",
        str(ports.trial.root / "authority.json"),
    ], "worker_startup_missing_no_site"
    assert requested["options"] == {
        "start_new_session": True,
        "env": {"PATH": "/usr/bin:/bin"},
        "stdin": -1,
        "stdout": -1,
        "stderr": -1,
    }


def test_supervisor_recusa_receita_legada_antes_do_spawn(startup_ports: StartupPorts) -> None:
    ports = startup_ports
    ports.trial.authority["child"]["argv"] = [
        sys.executable,
        "-I",
        "-B",
        "-c",
        "import time; time.sleep(4)",
    ]
    result = ports.trial.invoke("supervise")
    ports.record("supervisor_return", result)
    assert ports.observed("popen") == [], "legacy_recipe_admitted_before_spawn"
    assert ports.child is None
    assert ports.trial.calls == []
    assert result["status"] == "HELD"
    assert result["reason"] == "recovery_held reason=live_creation_fence_pending"


def test_worker_executa_receita_sem_site_apos_commit(
    startup_ports: StartupPorts,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ports = startup_ports
    expected = [sys.executable, "-I", "-B", "-S", "-c", "import time; time.sleep(4)"]
    _worker_input(ports, expected)
    result = _invoke_worker(ports, monkeypatch)
    assert len(ports.observed("execve")) == 1, ("amended_recipe_not_admitted", result)
    execution = ports.observed("execve")[0]
    assert execution["path"] == sys.executable
    assert execution["argv"] == expected
    assert execution["env"] == {"PATH": "/usr/bin:/bin"}
    checkpoint = json.loads(execution["checkpoint"])
    row = json.loads(execution["events"])
    assert checkpoint["head"] == row["hash"]
    assert (
        row["hash"]
        == hashlib.sha256(_encode({k: v for k, v in row.items() if k != "hash"})).hexdigest()
    )
    assert (
        checkpoint["binding"]["authority_sha256"]
        == hashlib.sha256(execution["authority"].encode()).hexdigest()
    )
    assert checkpoint["snapshot"] == row["snapshot"]
    assert row["kind"] == "process_identity"
    assert checkpoint["snapshot"]["launch"] == {"argv": expected, "active_deadline": 1580}
    assert row["process_identity"] == {"pid": PID, "pgid": PID, "boot_id": BOOT, "start_ticks": "7"}
    assert ports.observed("popen") == []
    assert ports.trial.calls == []


@pytest.mark.parametrize(
    "flags",
    [("-I", "-B"), ("-I", "-S", "-B"), ("-S", "-I", "-B")],
    ids=["legada", "site_antes_de_b", "site_antes_de_i"],
)
def test_worker_recusa_receita_sem_isolamento_exato(
    startup_ports: StartupPorts,
    monkeypatch: pytest.MonkeyPatch,
    flags: tuple[str, ...],
) -> None:
    ports = startup_ports
    _worker_input(ports, [sys.executable, *flags, "-c", "import time; time.sleep(4)"])
    result = _invoke_worker(ports, monkeypatch)
    assert ports.observed("execve") == [], "legacy_or_misplaced_site_recipe_executed"
    assert ports.observed("popen") == []
    assert result["status"] == "HELD"
    assert result["reason"] == "recovery_held reason=live_creation_fence_pending"


def _oracle_input(worker_flags: list[str], exec_flags: list[str]) -> dict[str, Any]:
    proof = calibration("N1")
    worker = [
        sys.executable,
        *worker_flags,
        "/calibration/r4_controller.py",
        "probe-worker",
        "--authority",
        "/calibration/authority.json",
    ]
    recipe = [sys.executable, *exec_flags, "-c", "import time; time.sleep(4)"]
    rows = proof["events"]
    for row in rows:
        if row["kind"] in {"spawn", "debit"}:
            row["argv"] = list(worker)
        if row["kind"] in {"proc", "exec_observed"}:
            argv = worker if row["time"] < 0.1 else recipe
            row["cmdline_hex"] = (b"\0".join(value.encode() for value in argv) + b"\0").hex()
    durable = next(row["proof"] for row in rows if row["kind"] == "durable_before_go")
    checkpoint = durable["checkpoint"]
    checkpoint["snapshot"]["launch"]["argv"] = list(recipe)
    event = json.loads(bytes.fromhex(durable["files"][0]["raw_hex"]))
    event["snapshot"] = checkpoint["snapshot"]
    event["hash"] = hashlib.sha256(
        _encode({k: v for k, v in event.items() if k != "hash"})
    ).hexdigest()
    checkpoint["head"] = event["hash"]
    for artifact, value in ((durable["files"][0], event), (durable["files"][1], checkpoint)):
        raw = _encode(value) + b"\n"
        artifact.update(raw_hex=raw.hex(), sha256=hashlib.sha256(raw).hexdigest())
    proof["after"][5:7] = [dict(durable["files"][1]), dict(durable["files"][0])]
    proof["snapshot"], proof["durable"] = checkpoint["snapshot"], [event]
    return proof


@pytest.mark.parametrize("isolated", [True, False], ids=["com_site_bloqueado", "sem_s"])
def test_oraculo_discrimina_isolamento_do_worker(
    startup_ports: StartupPorts,
    isolated: bool,
) -> None:
    flags = ["-I", "-B", "-S"] if isolated else ["-I", "-B"]
    proof = _oracle_input(flags, ["-I", "-B", "-S"])
    startup_ports.record("oracle_worker_input", proof)
    if isolated:
        native_oracle.launch(proof)
    else:
        with pytest.raises(AssertionError):
            native_oracle.launch(proof)


@pytest.mark.parametrize("boundary", ["durable", "live"])
@pytest.mark.parametrize("isolated", [True, False], ids=["com_site_bloqueado", "sem_s"])
def test_oraculo_discrimina_isolamento_do_exec(
    startup_ports: StartupPorts,
    boundary: str,
    isolated: bool,
) -> None:
    flags = ["-I", "-B", "-S"] if isolated else ["-I", "-B"]
    proof = _oracle_input(["-I", "-B", "-S"], flags)
    startup_ports.record("oracle_exec_input", {"boundary": boundary, "proof": proof})
    rows = proof["events"]
    durable = next(row["proof"] for row in rows if row["kind"] == "durable_before_go")
    reaped = next(row for row in rows if row["kind"] == "waitpid_result")
    function = native_oracle.durable if boundary == "durable" else native_oracle.live
    arguments = (durable, proof["identity"]) if boundary == "durable" else (proof, reaped)
    if isolated:
        function(*arguments)
    else:
        with pytest.raises(AssertionError):
            function(*arguments)
