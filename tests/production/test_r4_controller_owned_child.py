"""Recolhimento público do filho próprio após recusa anterior à liberação."""

from __future__ import annotations

import json
import math
import os
import stat
import subprocess
import sys
import time
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
import r4_controller_owned_child_oracle as pending_oracle
from r4_controller_unit_support import ANON, BOOT, CID, PID, Trial, assert_configs_absent, trial

if TYPE_CHECKING:
    from collections.abc import Iterator

__all__ = ["trial"]
READ_TEXT, ITERDIR = Path.read_text, Path.iterdir
A, B, TICKS_B = PID, PID + 1, "11"
CASES = [
    "recolhe_filho_bloqueado_apos_falha_de_identidade",
    "recolhe_filho_sem_sinalizar_registro_antigo_divergente",
    "supervisao_regular_recolhe_filho_e_preserva_fechamento",
    "limita_espera_apos_eof_sem_inventar_coleta",
]


class ReleasePipe(BytesIO):
    def __init__(self, model: Boundary) -> None:
        super().__init__()
        self.model = model

    def write(self, data: Any) -> int:
        self.model.record("go_attempt", {"bytes": data})
        assert data == b"GO\n", "unexpected_release_token"
        history = self.model.events()
        matching = [row for row in history if row.get("process_identity") == self.model.identity]
        assert matching, "go_before_durable_identity"
        assert history[-1]["kind"] == "process_identity", "go_before_durable_identity"
        self.model.go = True
        self.model.record("go", {"bytes": data})
        return super().write(data)

    def close(self) -> None:
        if not self.closed:
            self.model.eof_at = self.model.trial.clock
            self.model.eof_cap = min(5.0, self.model.remaining())
            self.model.record("eof", {"cap": self.model.eof_cap})
        super().close()


class OwnedChild:
    def __init__(self, model: Boundary) -> None:
        self.model, self.pid, self.returncode = model, B, None
        self.stdin = ReleasePipe(model)
        self.stdout, self.stderr = BytesIO(b"READY\n"), BytesIO()
        self.terminal: int | None = None
        self.collected = False

    def collect(self) -> int:
        assert self.terminal is not None, "collection_without_terminal"
        self.collected, self.returncode = True, self.terminal
        self.model.trial.alive = False
        self.model.record("collected", {"pid": B, "code": self.terminal})
        return self.terminal

    def progress(self, seconds: float) -> None:
        self.model.trial.clock += seconds
        self.terminal = 0 if self.model.go else 23
        self.model.record("exit", {"pid": B, "code": self.terminal})

    def poll(self) -> int | None:
        self.model.record("poll", {"pid": B})
        cooperative = self.model.case != "D" and not self.model.go
        pending_eof = self.terminal is None and self.model.eof_at is not None
        if pending_eof and cooperative and self.model.remaining() >= 0.01:
            self.progress(0.01)
        return None if self.terminal is None else self.collect()

    def wait(self, timeout: float | None = None) -> int:
        self.model.record("wait", {"pid": B, "timeout": timeout})
        assert timeout is not None, "unbounded_wait"
        assert math.isfinite(timeout), "unbounded_wait"
        assert timeout >= 0, "unbounded_wait"
        assert timeout <= self.model.remaining(), "wait_exceeds_cumulative_remaining"
        if self.terminal is not None:
            return self.collect()
        post_eof = self.model.eof_at is not None and not self.model.go
        if post_eof:
            assert self.model.post_blocking + timeout <= self.model.eof_cap, "cleanup_cap_renewed"
        needed = 0.25 if self.model.go else 0.01
        exits = self.model.go or (post_eof and self.model.case != "D")
        consumed = min(timeout, needed) if exits else timeout
        if post_eof:
            self.model.post_blocking += consumed
        if exits and consumed == needed:
            self.progress(consumed)
            return self.collect()
        self.model.trial.clock += consumed
        raise subprocess.TimeoutExpired(self.model.worker_argv(), timeout)


@dataclass
class Boundary:
    trial: Trial
    case: str
    records: list[dict[str, Any]] = field(default_factory=list)
    child: OwnedChild | None = None
    go: bool = False
    identity_fault: bool = False
    eof_at: float | None = None
    eof_cap: float = 0
    post_blocking: float = 0
    calls: int = 0

    @property
    def identity(self) -> dict[str, Any]:
        return {"pid": B, "pgid": B, "start_ticks": TICKS_B, "boot_id": BOOT}

    def record(self, event: str, details: dict[str, Any]) -> None:
        assert len(self.records) < 200, "boundary_trace_limit"
        self.records.append({"event": event, "time": self.trial.clock, **details})

    def remaining(self) -> float:
        return max(0.0, 900 - 599 - (self.trial.clock - 1000))

    def events(self) -> list[dict[str, Any]]:
        path = self.trial.root / "supervisor/events.jsonl"
        raw = READ_TEXT(path) if path.exists() else ""
        return [json.loads(row) for row in raw.splitlines()]

    def worker_argv(self) -> list[str]:
        entry = Path(__file__).with_name("r4_controller.py")
        return [
            sys.executable,
            "-I",
            "-B",
            "-S",
            str(entry),
            "probe-worker",
            "--authority",
            str(self.trial.root / "authority.json"),
        ]

    def spawn(self, argv: list[str], **kwargs: Any) -> OwnedChild:
        self.record("popen", {"argv": argv})
        assert self.child is None, "extra_child_launch"
        assert argv == self.worker_argv(), "unapproved_worker_argv"
        assert kwargs == {
            "start_new_session": True,
            "env": {"PATH": "/usr/bin:/bin"},
            "stdin": subprocess.PIPE,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
        }, "unapproved_worker_options"
        assert self.events()[-1]["kind"] == "launch_intent", "launch_before_durable_intent"
        self.child = OwnedChild(self)
        self.trial.alive = True
        self.calls += 1
        return self.child

    def present(self, pid: int) -> bool:
        if pid == A:
            return self.case == "B" and self.child is not None
        assert pid == B, "unknown_process_token"
        return self.child is not None and self.child.terminal is None

    def stat(self, pid: int) -> str:
        self.record("stat", {"pid": pid})
        assert pid in {A, B}, "unknown_process_token"
        if not self.present(pid):
            raise FileNotFoundError(str(pid))
        if pid == B and self.case != "C" and not self.identity_fault:
            self.identity_fault = True
            self.record("identity_fault", {"pid": B})
            raise PermissionError("synthetic_identity_read_failure")
        ticks = "99" if pid == A else TICKS_B
        return f"{pid} (Q3-fixture) " + " ".join(
            ["S", "1", str(pid), str(pid), *(["0"] * 15), ticks]
        )

    def read(self, path: Path, *args: Any, **kwargs: Any) -> str:
        if path == Path("/proc/sys/kernel/random/boot_id"):
            return BOOT
        if path.parts[:2] == ("/", "proc"):
            assert path in {Path(f"/proc/{A}/stat"), Path(f"/proc/{B}/stat")}, "unknown_proc_path"
            return self.stat(int(path.parent.name))
        roots = (self.trial.root, Path(__file__).parent)
        assert any(path.is_relative_to(root) for root in roots), "foreign_file_read"
        return READ_TEXT(path, *args, **kwargs)

    def iterdir(self, path: Path) -> Iterator[Path]:
        if path == Path("/proc"):
            self.record("inventory", {})
            return iter(Path(f"/proc/{pid}") for pid in (A, B) if self.present(pid))
        if path.parent == Path("/proc/self/fd"):
            return self.owned_alias(path)
        assert path.is_relative_to(self.trial.root), "foreign_directory_read"
        return ITERDIR(path)

    def owned_alias(self, path: Path) -> Iterator[Path]:
        assert path.name.isascii(), "invalid_directory_alias"
        assert path.name.isdecimal(), "invalid_directory_alias"
        descriptor = int(path.name)
        try:
            opened = os.fstat(descriptor)
            assert stat.S_ISDIR(opened.st_mode), "descriptor_not_directory"
            target = Path(os.readlink(path)).resolve(strict=True)
            root = self.trial.root.resolve(strict=True)
            assert target.is_relative_to(root), "foreign_directory_alias"
            named = os.stat(target, follow_symlinks=False)
            identity = (opened.st_dev, opened.st_ino)
            assert identity == (named.st_dev, named.st_ino), "descriptor_identity_mismatch"
            entries = list(ITERDIR(path))
            after = os.fstat(descriptor)
            assert identity == (after.st_dev, after.st_ino), "descriptor_changed"
        except OSError as error:
            raise AssertionError("invalid_directory_alias") from error
        self.record("owned_directory_alias", {"target": str(target), "identity": identity})
        return iter(entries)

    def getpgid(self, pid: int) -> int:
        self.record("getpgid", {"pid": pid})
        assert pid in {A, B}, "unknown_process_token"
        if not self.present(pid):
            raise ProcessLookupError(pid)
        return pid

    def waitpid(self, pid: int, options: int) -> tuple[int, int]:
        self.record("waitpid", {"pid": pid, "options": options})
        assert pid in {A, B}, "unknown_waitpid"
        assert options == os.WNOHANG, "unknown_waitpid"
        if pid == A:
            raise ChildProcessError(pid)
        assert self.child is not None, "wait_without_owned_child"
        code = self.child.poll()
        return (0, 0) if code is None else (B, code << 8)

    def deny(self, *args: Any, **kwargs: Any) -> Any:
        self.record("denied_process_operation", {"args": args, "kwargs": kwargs})
        raise AssertionError("unreleased_process_operation")

    def docker(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.record("dispatch", {"argv": argv})
        assert self.case == "C", "dispatch_after_pre_release_refusal"
        return self.trial.docker(argv, **kwargs)

    def install(self, patch: pytest.MonkeyPatch) -> None:
        self.trial.authority["accounting"]["elapsed_seconds"] = 599
        patch.setattr(subprocess, "Popen", self.spawn)
        patch.setattr(subprocess, "run", self.docker)
        patch.setattr(Path, "read_text", lambda path, *a, **kw: self.read(path, *a, **kw))
        patch.setattr(Path, "iterdir", lambda path: self.iterdir(path))
        patch.setattr(os, "getpgid", self.getpgid)
        patch.setattr(os, "waitpid", self.waitpid)
        for name in (
            "kill",
            "killpg",
            "execve",
            "execv",
            "execvp",
            "execvpe",
            "execl",
            "execle",
            "execlp",
            "execlpe",
        ):
            patch.setattr(os, name, self.deny)
        patch.setattr(time, "monotonic", lambda: self.trial.clock)
        patch.setattr(time, "sleep", self.deny)


def _assert_reachable(model: Boundary) -> OwnedChild:
    assert model.calls == 1, "launch_schedule_not_reached"
    assert model.child is not None, "launch_schedule_not_reached"
    assert A != B
    assert model.trial.authority["process"]["pid"] == A
    assert model.trial.authority["process"]["start_ticks"] != TICKS_B
    assert not [row for row in model.records if row["event"] == "denied_process_operation"]
    if model.case != "C":
        assert model.identity_fault, "identity_fault_schedule_not_reached"
    return model.child


def _assert_pre_release(model: Boundary, result: dict[str, Any], before: str) -> None:
    assert result.get("status") == "HELD"
    assert not model.go
    assert not model.trial.signals
    assert not model.trial.calls
    assert not [row for row in model.records if row["event"] == "dispatch"]
    assert json.dumps(model.trial.objects, sort_keys=True) == before
    assert (model.trial.root / "runtime/docker-config/config.json").read_bytes() == b"{}\n"
    assert (model.trial.root / "recovery-config/config.json").read_bytes() == b"{}\n"
    assert model.eof_at is not None, "abandoned_release_pipe_left_open"
    assert model.child is not None
    assert model.child.stdin.closed
    assert not any(row.get("kind") == "closed" for row in model.events()), "false_closed"
    records = [row.get("snapshot", {}).get("process_record", {}) for row in model.events()]
    assert not any(row.get("start_ticks") == "99" for row in records), "unowned_A_adopted"


def _assert_after_eof(model: Boundary, result: dict[str, Any]) -> None:
    eof = next(i for i, row in enumerate(model.records) if row["event"] == "eof")
    attempts = [
        row
        for row in model.records[eof + 1 :]
        if row["event"] in {"wait", "poll", "waitpid"} and row.get("pid") == B
    ]
    assert model.post_blocking <= model.eof_cap, "post_eof_budget_exceeded"
    assert model.child is not None
    if model.case == "D":
        checkpoint = model.trial.root / "supervisor/checkpoint.json"
        documents = [*model.events(), json.loads(READ_TEXT(checkpoint))]
        pending_oracle.assert_pending_claims(model.child, result, documents)
        assert attempts, "no_bounded_post_eof_collection_attempt"
        assert not model.child.collected, "fabricated_terminal"
        assert model.child.terminal is None, "fabricated_terminal"
        return
    collected = [row for row in model.records[eof + 1 :] if row["event"] == "collected"]
    reason = (
        "child_unreaped_after_stop_refusal" if model.case == "B" else "child_unreaped_after_eof"
    )
    assert collected, reason
    assert model.child.collected, reason


def test_modelo_separa_registro_antigo_de_filho_proprio(trial: Trial) -> None:
    model = Boundary(trial, "A")
    child = model.child = OwnedChild(model)
    assert A != B
    assert child.pid == B
    with pytest.raises(ChildProcessError):
        model.waitpid(A, os.WNOHANG)
    assert not child.collected
    assert model.waitpid(B, os.WNOHANG) == (0, 0)
    assert not child.collected
    with pytest.raises(AssertionError, match="unknown_process_token"):
        model.getpgid(B + 1)
    with pytest.raises(AssertionError, match="unknown_waitpid"):
        model.waitpid(B + 1, os.WNOHANG)
    with pytest.raises(AssertionError, match="unknown_proc_path"):
        model.read(Path("/proc/self/stat"))


def test_modelo_exige_eof_e_observacao_terminal_para_coleta(trial: Trial) -> None:
    model = Boundary(trial, "A")
    child = model.child = OwnedChild(model)
    with pytest.raises(subprocess.TimeoutExpired):
        child.wait(0.1)
    assert child.poll() is None
    assert not child.collected
    child.stdin.close()
    assert child.terminal is None
    assert not child.collected
    assert child.wait(0.02) == 23
    assert child.collected
    assert child.wait(0) == 23
    child.stdin.close()
    assert len([row for row in model.records if row["event"] == "eof"]) == 1


def test_modelo_poll_terminal_coleta_somente_filho_proprio(trial: Trial) -> None:
    model = Boundary(trial, "A")
    child = model.child = OwnedChild(model)
    child.terminal = 17
    assert not child.collected
    assert child.poll() == 17
    assert child.collected
    with pytest.raises(ChildProcessError):
        model.waitpid(A, os.WNOHANG)
    assert child.returncode == 17


@pytest.mark.parametrize("remaining", [0.0, 0.5, 301.0], ids=["sem-saldo", "fracao", "reserva"])
def test_modelo_limita_pendente_sem_inventar_saida(trial: Trial, remaining: float) -> None:
    model = Boundary(trial, "D")
    child = model.child = OwnedChild(model)
    trial.clock = 1301 - remaining
    child.stdin.close()
    with pytest.raises(subprocess.TimeoutExpired):
        child.wait(min(5.0, remaining))
    assert child.poll() is None
    assert not child.collected
    assert child.terminal is None
    assert model.post_blocking == min(5.0, remaining)
    assert model.eof_cap == min(5.0, remaining)


def test_modelo_libera_go_apenas_apos_identidade_duravel(trial: Trial) -> None:
    model = Boundary(trial, "C")
    child = model.child = OwnedChild(model)
    with pytest.raises(AssertionError, match="go_before_durable_identity"):
        child.stdin.write(b"GO\n")
    assert not model.go
    path = trial.root / "supervisor/events.jsonl"
    path.write_text(
        json.dumps({"kind": "process_identity", "process_identity": model.identity}) + "\n"
    )
    assert child.stdin.write(b"GO\n") == 3
    assert model.go
    assert child.stdin.getvalue() == b"GO\n"
    assert [row["event"] for row in model.records] == ["go_attempt", "go_attempt", "go"]


@pytest.mark.parametrize("variant", ["owned", "foreign", "invalid"])
def test_modelo_atesta_alias_de_diretorio_proprio(trial: Trial, variant: str) -> None:
    model = Boundary(trial, "C")
    directory = trial.root / "descriptor-owned"
    if variant == "foreign":
        directory = trial.root.with_name(trial.root.name + "-outside")
    directory.mkdir()
    (directory / "visible.txt").write_text("fixture-only\n")
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    alias = Path(f"/proc/self/fd/{descriptor}")
    try:
        if variant == "invalid":
            os.close(descriptor)
            descriptor = -1
        if variant == "owned":
            assert {entry.name for entry in model.iterdir(alias)} == {"visible.txt"}
            assert model.records[-1]["event"] == "owned_directory_alias"
        else:
            reason = (
                "foreign_directory_alias" if variant == "foreign" else "invalid_directory_alias"
            )
            with pytest.raises(AssertionError, match=reason):
                list(model.iterdir(alias))
            assert not model.records
    finally:
        if descriptor >= 0:
            os.close(descriptor)


@pytest.mark.parametrize("case", pending_oracle.ORACLE_CASES)
def test_oraculo_recusa_prova_falsa_do_filho_pendente(trial: Trial, case: str) -> None:
    model = Boundary(trial, "D")
    child = model.child = OwnedChild(model)
    result, documents = pending_oracle.oracle_claim(case, A, B)
    if case == "handle":
        child.returncode = 0
    if case in {"old-a", "pending", "timeout"}:
        pending_oracle.assert_pending_claims(child, result, documents)
        return
    with pytest.raises(AssertionError, match="pending_B"):
        pending_oracle.assert_pending_claims(child, result, documents)


@pytest.mark.parametrize("case", ["A", "B", "C", "D"], ids=CASES)
def test_recolhe_filho_proprio_sem_renovar_saldo(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    model = Boundary(trial, case)
    before = json.dumps(trial.objects, sort_keys=True)
    model.install(monkeypatch)
    result = trial.invoke("supervise")
    child = _assert_reachable(model)
    if case != "C":
        _assert_pre_release(model, result, before)
        if case == "B":
            assert model.present(A), "unrelated_A_disappeared"
            assert any(
                row["event"] == "stat" and row["pid"] == A
                for row in model.records[
                    model.records.index(
                        next(row for row in model.records if row["event"] == "popen")
                    )
                    + 1 :
                ]
            )
        _assert_after_eof(model, result)
        return
    assert result.get("status") == "CLOSED"
    assert model.go
    assert child.collected
    assert child.returncode == 0
    assert CID not in trial.objects
    assert ANON not in trial.objects
    assert not trial.signals
    assert model.post_blocking == 0
    assert_configs_absent(trial)
    assert result.get("child_allowance_seconds") == 1
