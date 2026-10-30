"""Observadores públicos de regressão, com arquivos próprios e processos virtuais."""

from __future__ import annotations

import json
import os
import subprocess
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any

from r4_controller_unit_support import CID, PID, Trial, VirtualChild

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest

REAL_OPEN, REAL_PATH_OPEN = os.open, Path.open
REAL_FSYNC, REAL_WRITE, REAL_UNLINK = os.fsync, os.write, Path.unlink
SENTINEL = b"FIX1_APPEND_SENTINEL\n"
CHILD_STDOUT, CHILD_STDERR = b"FIX1_CHILD_STDOUT\n", b"FIX1_CHILD_STDERR\n"


def owned_bytes(root: Path, path: Path) -> bytes:
    """Returns: bytes independentes de arquivo regular próprio sem seguir links."""
    assert path.resolve().is_relative_to(root), "observer_foreign_read"
    assert not path.is_symlink(), "observer_symlink_read"
    fd = REAL_OPEN(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        with os.fdopen(fd, "rb", closefd=False) as stream:
            return stream.read()
    finally:
        os.close(fd)


def inode(path: Path) -> list[int]:
    """Returns: identidade física sem seguir o objeto final."""
    value = path.lstat()
    return [value.st_dev, value.st_ino]


@dataclass
class Observer:
    trial: Trial
    patch: pytest.MonkeyPatch
    scenario: dict[str, Any]
    records: list[dict[str, Any]] = field(default_factory=list, init=False)
    config_hit: bool = field(default=False, init=False)
    journal_hit: bool = field(default=False, init=False)
    budget_hit: bool = field(default=False, init=False)
    guard: str = field(default="", init=False)
    original_inode: list[int] = field(default_factory=list, init=False)
    replacement_inode: list[int] = field(default_factory=list, init=False)
    child: ObservedChild | None = field(default=None, init=False)
    base_read: Callable[..., str] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.base_read = Path.read_text
        self.patch.setattr(subprocess, "run", self.docker)
        self.patch.setattr(subprocess, "Popen", self.spawn)
        self.patch.setattr(os, "waitpid", self.waitpid)
        self.patch.setattr(os, "killpg", self.killpg)
        self.patch.setattr(os, "open", self.open)
        self.patch.setattr(os, "write", self.write)
        self.patch.setattr(os, "fsync", self.fsync)
        self.patch.setattr(Path, "open", lambda path, *a, **kw: self.path_open(path, *a, **kw))
        self.patch.setattr(Path, "unlink", lambda path, *a, **kw: self.unlink(path, *a, **kw))
        self.patch.setattr(Path, "read_text", lambda path, *a, **kw: self.read(path, *a, **kw))
        self.record("observer_installed", {"scenario": self.scenario})

    @property
    def supervisor(self) -> Path:
        """Returns: saída exclusiva da tentativa sintética."""
        return self.trial.root / "supervisor"

    @property
    def config(self) -> Path:
        """Returns: configuração selecionada pelo caso de troca de inode."""
        name = (
            "runtime/docker-config"
            if self.scenario.get("role") == "original"
            else "recovery-config"
        )
        return self.trial.root / name

    def record(self, kind: str, details: dict[str, Any]) -> None:
        """Preserva tentativas antes de negar a fronteira estrita."""
        self.records.append({"event": kind, **details})
        path = self.trial.root / "regression-trace.json"
        fd = REAL_OPEN(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as stream:
            stream.write(json.dumps(self.records, indent=2) + "\n")

    def events(self) -> list[dict[str, Any]]:
        """Returns: registros duráveis públicos da tentativa, sem executar helpers."""
        path = self.supervisor / "events.jsonl"
        if not path.exists():
            return []
        rows = [json.loads(line) for line in owned_bytes(self.trial.root, path).splitlines()]
        assert all(isinstance(row, dict) for row in rows), "observer_event_shape"
        return rows

    def attempts(self, kind: str) -> list[dict[str, Any]]:
        """Returns: todas as tentativas registradas da fronteira indicada."""
        return [row for row in self.records if row["event"] == kind]

    def docker(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        """Returns: resposta virtual somente após observar e validar o saldo."""
        account = self.trial.authority["accounting"]
        remaining = 900 - account["elapsed_seconds"] - self.trial.clock + account["last_monotonic"]
        timeout = kwargs.get("timeout")
        self.record(
            "dispatch_attempt", {"args": argv[5:], "timeout": timeout, "remaining": remaining}
        )
        if not isinstance(timeout, (int, float)) or not 0 < timeout <= min(5, remaining):
            raise RuntimeError("observer_denied reason=dispatch_budget")
        return self.trial.docker(argv, **kwargs)

    def spawn(self, argv: list[str], **kwargs: Any) -> ObservedChild:
        """Returns: worker virtual após o roteador aceito verificar argv e opções."""
        self.record("popen_attempt", {"argv": argv})
        child = self.trial.spawn(argv, **kwargs)
        self.child = ObservedChild(child, self)
        return self.child

    def waitpid(self, pid: int, flags: int) -> tuple[int, int]:
        """Returns: observação virtual sem consultar PIDs do host."""
        self.record("waitpid_attempt", {"pid": pid, "flags": flags})
        assert pid == PID, "observer_foreign_wait"
        assert flags == os.WNOHANG, "observer_blocking_wait"
        if self.child is None:
            raise ChildProcessError("virtual_nonchild")
        if self.trial.alive:
            return 0, 0
        return pid, (self.child.returncode or 0) << 8

    def killpg(self, pgid: int, signum: int) -> None:
        """Registra sinais virtuais antes de rejeitar identidade não comprovada."""
        self.record("signal_attempt", {"pgid": pgid, "signum": signum, "guard": self.guard})
        if pgid != PID or self.guard == "identidade":
            raise RuntimeError("observer_denied reason=signal_identity")
        self.trial.killpg(pgid, signum)

    def read(self, path: Path, *args: Any, **kwargs: Any) -> str:
        """Returns: proc virtual aceito, com a divergência declarada após timeout."""
        value = self.base_read(path, *args, **kwargs)
        if self.guard == "identidade" and path == Path(f"/proc/{PID}/stat"):
            return value.rsplit(" ", 1)[0] + " 99"
        return value

    def _path(self, value: Any, directory: int | None = None) -> Path:
        path = Path(value)
        if not path.is_absolute() and directory is not None:
            path = Path(os.readlink(f"/proc/self/fd/{directory}")) / path
        return path

    def open(self, path: Any, *args: Any, **kwargs: Any) -> int:
        """Returns: descritor real de arquivo, observando somente a troca própria."""
        flags = args[0] if args else kwargs.get("flags", 0)
        target = self._path(path, kwargs.get("dir_fd"))
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            assert target.resolve().is_relative_to(self.trial.root), "observer_foreign_open"
        if flags & os.O_DIRECTORY and target == self.config and not self.config_hit:
            self._config_open()
        return REAL_OPEN(path, *args, **kwargs)

    def _config_open(self) -> None:
        if self.scenario.get("kind") != "config":
            return
        rows = self.events()
        if not rows or rows[-1].get("kind") != "config_remove_intent":
            return
        if rows[-1].get("payload", {}).get("path") != str(self.config):
            return
        self.config_hit = True
        self.original_inode = inode(self.config)
        if self.scenario["swap"]:
            self.config.rename(self.trial.root / "parked-original-config")
            self.config.mkdir()
            (self.config / "config.json").write_bytes(b"{}\n")
            self.replacement_inode = inode(self.config)
            assert self.original_inode != self.replacement_inode
        self.record(
            "config_open_hook",
            {"original": self.original_inode, "replacement": self.replacement_inode},
        )

    def unlink(self, path: Path, *args: Any, **kwargs: Any) -> None:
        """Observa o inode atingido antes de delegar apenas remoção própria."""
        target = path.resolve()
        assert target.is_relative_to(self.trial.root), "observer_foreign_unlink"
        self.record("unlink_attempt", {"path": str(target), "parent_inode": inode(target.parent)})
        REAL_UNLINK(path, *args, **kwargs)

    def path_open(self, path: Path, *args: Any, **kwargs: Any) -> Any:
        """Returns: stream real observando o append público do journal próprio."""
        mode = args[0] if args else kwargs.get("mode", "r")
        if any(flag in mode for flag in "wax+"):
            assert path.resolve().is_relative_to(self.trial.root), "observer_foreign_path_write"
        if path == self.supervisor / "docker-commands.jsonl" and "a" in mode:
            self._journal_append("Path.open")
        return REAL_PATH_OPEN(path, *args, **kwargs)

    def write(self, fd: int, payload: bytes) -> int:
        """Returns: escrita real no descritor, após observar append do journal."""
        target = Path(os.readlink(f"/proc/self/fd/{fd}"))
        assert target.is_relative_to(self.trial.root), "observer_foreign_write"
        if target == self.supervisor / "docker-commands.jsonl":
            self._journal_append("os.write")
        return REAL_WRITE(fd, payload)

    def _journal_append(self, boundary: str) -> None:
        if self.scenario.get("kind") != "journal" or self.journal_hit:
            return
        if not any(row.get("kind") == "configs_validated" for row in self.events()):
            return
        self.journal_hit = True
        journal = self.supervisor / "docker-commands.jsonl"
        variant = self.scenario["variant"]
        if variant != "estavel":
            journal.rename(self.trial.root / "parked-original-journal")
            if variant == "symlink":
                journal.symlink_to(self.trial.root / "append-sentinel")
            else:
                journal.write_bytes(SENTINEL)
        self.record("journal_append_hook", {"boundary": boundary, "variant": variant})

    def fsync(self, fd: int) -> None:
        """Sincroniza arquivo próprio antes de avançar o relógio no fence exato."""
        target = Path(os.readlink(f"/proc/self/fd/{fd}"))
        assert target.is_relative_to(self.trial.root), "observer_foreign_fsync"
        REAL_FSYNC(fd)
        if self.scenario.get("kind") != "budget" or self.budget_hit:
            return
        if target != self.supervisor:
            return
        self._advance_after_started()

    def _advance_after_started(self) -> None:
        rows = self.events()
        if not rows or rows[-1].get("kind") != "transport_started":
            return
        event = rows[-1]
        if event.get("payload", {}).get("argv", [])[5:] != ["rm", "--force", CID]:
            return
        checkpoint = json.loads(owned_bytes(self.trial.root, self.supervisor / "checkpoint.json"))
        if checkpoint.get("head") != event["hash"]:
            return
        self.budget_hit = True
        before = self.trial.clock
        self.trial.clock += self.scenario["delay"]
        self.record(
            "started_fence_elapsed",
            {"before": before, "after": self.trial.clock, "head": event["hash"]},
        )

    def timed_out(self, error: subprocess.TimeoutExpired) -> None:
        """Registra o terminal virtual antes de aplicar o controle de autorização."""
        self.record("child_timeout", {"timeout": error.timeout, "error": repr(error)})
        self.guard = self.scenario.get("guard", "")
        if self.guard == "saldo":
            self.trial.clock += 301
        self.record("post_timeout_guard", {"guard": self.guard, "clock": self.trial.clock})


class ObservedChild:
    """Preserva o protocolo virtual aceito, com saída e terminal controlados."""

    def __init__(self, child: VirtualChild, observer: Observer) -> None:
        self.child, self.observer = child, observer
        self.pid, self.stdin = child.pid, child.stdin
        self.stdout, self.stderr = BytesIO(b"READY\n" + CHILD_STDOUT), BytesIO(CHILD_STDERR)
        self.returncode: int | None = None

    def poll(self) -> int | None:
        """Returns: estado virtual coerente com o resultado observado de wait."""
        return None if self.child.poll() is None else self.returncode or 0

    def wait(self, timeout: float | None = None) -> int:
        """Returns: terminal virtual, sem esperar por qualquer processo real."""
        self.observer.record(
            "child_wait_attempt", {"timeout": timeout, "clock": self.observer.trial.clock}
        )
        try:
            code = self.child.wait(timeout)
        except subprocess.TimeoutExpired as error:
            self.observer.timed_out(error)
            raise
        if self.observer.scenario.get("outcome") == "saida-17":
            code = 17
        self.returncode = self.child.returncode = code
        self.observer.record("child_wait_returned", {"returncode": code})
        return code
