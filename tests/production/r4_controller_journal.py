"""Journal durável, exclusão de controladores e retomada por prefixo validado."""

from __future__ import annotations

import fcntl
import json
import os
import stat
import subprocess
from typing import TYPE_CHECKING, Any

from processor_container_support import DockerTransport

if TYPE_CHECKING:
    from pathlib import Path

from r4_controller_state import (
    Authority,
    Budget,
    anchored_directory,
    canonical,
    mapping,
    open_directory,
    owned,
    path_identity,
    read_owned,
    require,
    sha,
)

ZERO = "0" * 64


def write_all(fd: int, raw: bytes) -> None:
    """Persiste todos os bytes mesmo quando a fronteira aceita escrita parcial."""
    cursor = 0
    while cursor < len(raw):
        count = os.write(fd, raw[cursor:])
        require(isinstance(count, int) and 0 < count <= len(raw) - cursor, "short_write")
        cursor += count


def sync_file(path: Path) -> None:
    """Sincroniza o arquivo exato sem seguir links."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sync_directory(path: Path) -> None:
    """Sincroniza a entrada do diretório próprio."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class DurableLog:
    """Serializa decisões com checkpoint inicial anterior ao primeiro evento."""

    def __init__(self, output: Path, authority: Authority, budget: Budget) -> None:
        self.output, self.authority, self.budget = output, authority, budget
        self.sequence, self.head = 0, ZERO
        self.snapshot: dict[str, Any] = {}
        self.binding: dict[str, Any] = {}
        self.session_fd: int | None = None
        self.transaction_fd: int | None = None
        self.directory_fd: int | None = None
        self.replayed = False

    def __enter__(self) -> DurableLog:
        owned(self.authority.root, str(self.output))
        self.output.mkdir(mode=0o700, exist_ok=True)
        self.binding = {
            "authority_sha256": self.authority.sha256,
            "directory": path_identity(self.output),
        }
        try:
            self.directory_fd = open_directory(self.output)
            self.session_fd = self._open("controller.lock", os.O_RDWR | os.O_CREAT)
            fcntl.flock(self.session_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.transaction_fd = self._open("state.lock", os.O_RDWR | os.O_CREAT)
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, *_arguments: Any) -> None:
        for fd in (self.transaction_fd, self.session_fd, self.directory_fd):
            if fd is not None:
                os.close(fd)
        self.transaction_fd = self.session_fd = None
        self.directory_fd = None

    def _open(self, name: str, flags: int) -> int:
        path = owned(self.authority.root, str(self.output / name))
        self._check_binding()
        require(self.directory_fd is not None, "directory_descriptor")
        fd = os.open(path.name, flags | os.O_NOFOLLOW, 0o600, dir_fd=self.directory_fd)
        try:
            require(stat.S_ISREG(os.fstat(fd).st_mode), "journal_file_type")
        except BaseException:
            os.close(fd)
            raise
        return fd

    def _check_binding(self) -> None:
        owned(self.authority.root, str(self.output))
        require(path_identity(self.output) == self.binding["directory"], "supervisor_replaced")
        if self.directory_fd is not None:
            anchored_directory(self.directory_fd, self.output)

    def _document(self) -> dict[str, Any]:
        self._check_binding()
        self.budget.observe()
        return {
            "schema_version": "cnesdata.r4.checkpoint.v1",
            "binding": self.binding,
            "sequence": self.sequence,
            "head": self.head,
            "accounting": self.budget.accounting,
            "snapshot": self.snapshot,
        }

    def _save(self) -> None:
        raw = canonical(self._document()) + b"\n"
        fd = self._open("checkpoint.next", os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
        try:
            write_all(fd, raw)
            os.fsync(fd)
        finally:
            os.close(fd)
        self._check_binding()
        owned(self.authority.root, str(self.output / "checkpoint.json"))
        require(self.directory_fd is not None, "directory_descriptor")
        assert self.directory_fd is not None
        anchor = anchored_directory(self.directory_fd, self.output)
        os.replace(anchor / "checkpoint.next", anchor / "checkpoint.json")
        os.fsync(self.directory_fd)

    def checkpoint(self, snapshot: dict[str, Any]) -> None:
        """Persiste snapshot sem alterar o ledger nem promover temporários antigos."""
        require(self.transaction_fd is not None, "transaction_lock")
        assert self.transaction_fd is not None
        fcntl.flock(self.transaction_fd, fcntl.LOCK_EX)
        try:
            self.snapshot = snapshot
            self._save()
        finally:
            fcntl.flock(self.transaction_fd, fcntl.LOCK_UN)

    def load(self) -> dict[str, Any]:
        """Returns: estado do último prefixo completo ou erro em evidência divergente."""
        self._check_binding()
        checkpoint_path = owned(self.authority.root, str(self.output / "checkpoint.json"))
        events_path = self.output / "events.jsonl"
        if not checkpoint_path.exists():
            for name in ("events.jsonl", "docker-commands.jsonl"):
                path = owned(self.authority.root, str(self.output / name))
                require(
                    not path.exists() or not read_owned(self.authority.root, str(path)),
                    "checkpoint_missing",
                )
            return {}
        checkpoint = mapping(json.loads(read_owned(self.authority.root, str(checkpoint_path))))
        require(
            checkpoint.get("schema_version") == "cnesdata.r4.checkpoint.v1", "checkpoint_schema"
        )
        require(checkpoint.get("binding") == self.binding, "checkpoint_binding")
        rows = self._events(events_path)
        self._validate_transport(rows)
        committed = checkpoint.get("sequence")
        require(type(committed) is int and 0 <= committed <= len(rows), "checkpoint_ahead")
        assert isinstance(committed, int)
        expected_head = rows[committed - 1]["hash"] if committed else ZERO
        require(checkpoint.get("head") == expected_head, "checkpoint_divergent")
        if committed:
            require(
                checkpoint.get("snapshot") == rows[committed - 1]["snapshot"], "snapshot_divergent"
            )
        current = rows[-1] if rows else checkpoint
        self.sequence, self.head = len(rows), rows[-1]["hash"] if rows else ZERO
        self.snapshot = mapping(current.get("snapshot"))
        fd = self._open("docker-commands.jsonl", os.O_RDONLY)
        try:
            self._check_transport(fd)
        finally:
            os.close(fd)
        self.budget.restore(mapping(current.get("accounting")))
        self.replayed = committed < len(rows)
        if self.replayed:
            sync_file(events_path)
            self.checkpoint(self.snapshot)
        return self.snapshot

    def _validate_transport(self, events: list[dict[str, Any]]) -> None:
        path = owned(self.authority.root, str(self.output / "docker-commands.jsonl"))
        recorded = [row for row in events if row["kind"].startswith("transport_")]
        if not path.exists():
            require(not recorded, "transport_missing")
            return
        raw = read_owned(self.authority.root, str(path))
        require(not raw or raw.endswith(b"\n"), "transport_torn")
        actual = [mapping(json.loads(line)) for line in raw.splitlines()]
        expected = [
            {"event": row["kind"].removeprefix("transport_"), **row["payload"]} for row in recorded
        ]
        require(actual == expected, "transport_divergent")

    def _events(self, path: Path) -> list[dict[str, Any]]:
        if not path.exists():
            return []
        raw = read_owned(self.authority.root, str(path))
        require(not raw or raw.endswith(b"\n"), "events_torn")
        rows: list[dict[str, Any]] = []
        previous = ZERO
        for line in raw.splitlines():
            row = mapping(json.loads(line))
            self._validate_event(row, (len(rows) + 1, previous))
            rows.append(row)
            previous = row["hash"]
        return rows

    def _validate_event(self, row: dict[str, Any], position: tuple[int, str]) -> None:
        sequence, previous = position
        require(
            row.get("sequence") == sequence and row.get("previous_hash") == previous, "event_chain"
        )
        require(row.get("authority_sha256") == self.authority.sha256, "event_authority")
        require(row.get("operation_id") == f"{self.authority.sha256}:{sequence}", "event_operation")
        expected = sha(canonical({key: value for key, value in row.items() if key != "hash"}))
        require(row.get("hash") == expected, "event_hash")
        mapping(row.get("snapshot"))
        mapping(row.get("accounting"))

    def bind(self, inputs: dict[str, Any]) -> dict[str, Any]:
        """Returns: fatos ligados às entradas imutáveis, com seed durável na primeira chamada."""
        if self.snapshot:
            require(self.snapshot.get("inputs") == inputs["inputs"], "input_drift")
            require(self.snapshot.get("ledger") == inputs["ledger"], "ledger_drift")
            return self.snapshot
        self.snapshot = inputs
        self._initialize_transport()
        self.checkpoint(self.snapshot)
        return self.snapshot

    def _initialize_transport(self) -> None:
        path = owned(self.authority.root, str(self.output / "docker-commands.jsonl"))
        previous = path.lstat() if path.exists() else None
        flags = os.O_WRONLY | (os.O_APPEND if previous else os.O_CREAT | os.O_EXCL)
        fd = self._open(path.name, flags)
        try:
            current = os.fstat(fd)
            require(current.st_size == 0, "transport_initial_nonempty")
            if previous is not None:
                require(
                    (current.st_dev, current.st_ino) == (previous.st_dev, previous.st_ino),
                    "transport_initial_race",
                )
            self.snapshot["transport_identity"] = [current.st_dev, current.st_ino]
            self._check_transport(fd)
            os.fsync(fd)
            require(self.directory_fd is not None, "directory_descriptor")
            assert self.directory_fd is not None
            os.fsync(self.directory_fd)
            self._check_transport(fd)
        finally:
            os.close(fd)

    def _check_transport(self, fd: int) -> None:
        self._check_binding()
        path = owned(self.authority.root, str(self.output / "docker-commands.jsonl"))
        expected = self.snapshot.get("transport_identity")
        for current in (os.fstat(fd), path.lstat()):
            require(stat.S_ISREG(current.st_mode), "transport_file_type")
            require([current.st_dev, current.st_ino] == expected, "transport_replaced")

    def append(self, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Returns: evento completo sincronizado antes de qualquer dispatch dependente."""
        require(self.snapshot and (self.output / "checkpoint.json").is_file(), "seed_missing")
        require(self.transaction_fd is not None, "transaction_lock")
        assert self.transaction_fd is not None
        fcntl.flock(self.transaction_fd, fcntl.LOCK_EX)
        try:
            return self._append_locked(kind, payload)
        finally:
            fcntl.flock(self.transaction_fd, fcntl.LOCK_UN)

    def _append_locked(self, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        self._check_binding()
        self.budget.observe()
        sequence = self.sequence + 1
        event = {
            "sequence": sequence,
            "operation_id": f"{self.authority.sha256}:{sequence}",
            "authority_sha256": self.authority.sha256,
            "previous_hash": self.head,
            "kind": kind,
            "payload": payload,
            "accounting": self.budget.accounting,
            "snapshot": self.snapshot,
        }
        if kind == "process_identity":
            event["process_identity"] = payload["process_identity"]
        event["hash"] = sha(canonical(event))
        fd = self._open("events.jsonl", os.O_WRONLY | os.O_CREAT | os.O_APPEND)
        try:
            write_all(fd, canonical(event) + b"\n")
            os.fsync(fd)
        finally:
            os.close(fd)
        self.sequence, self.head = sequence, event["hash"]
        self._save()
        return event

    def record_transport(self, row: dict[str, Any]) -> None:
        """Publica bytes próprios antes do evento durável e de qualquer dispatch."""
        snapshot = json.loads(canonical(row))
        terminal = "code" in snapshot or "error" in snapshot
        event = "finished" if terminal else "started"
        fd = self._open("docker-commands.jsonl", os.O_WRONLY | os.O_APPEND)
        try:
            self._check_transport(fd)
            write_all(fd, canonical({"event": event, **snapshot}) + b"\n")
            os.fsync(fd)
            self._check_transport(fd)
            self.append("transport_" + event, snapshot)
            self._check_transport(fd)
        finally:
            os.close(fd)


class RecoveryTransport(DockerTransport):
    """Mantém parsing aceito com publicação própria e saldo após o fence durável."""

    def __init__(self, config: Path, log: DurableLog, budget: Budget) -> None:
        super().__init__(config, log.output / "docker-commands.jsonl")
        self.log, self.budget = log, budget

    def _publish(self, row: dict[str, Any], event: str) -> None:
        terminal = "code" in row or "error" in row
        require(event == ("finished" if terminal else "started"), "transport_event")
        self.log.record_transport(row)

    def _execute(self, arguments: list[str], timeout: float) -> dict[str, Any]:
        row: dict[str, Any] = {
            "argv": [
                "/usr/bin/docker",
                "--config",
                str(self.config),
                "--context",
                "default",
                *arguments,
            ]
        }
        self._publish(row, "started")
        timeout = self.budget.timeout()
        try:
            result = subprocess.run(  # noqa: S603
                row["argv"],
                check=False,
                capture_output=True,
                text=True,
                timeout=timeout,
                env={"PATH": "/usr/bin:/bin"},
            )
            row.update(code=result.returncode, stdout=result.stdout, stderr=result.stderr)
        except (subprocess.TimeoutExpired, OSError) as error:
            row["error"] = repr(error)
            raise RuntimeError("setup_error reason=docker_command") from error
        finally:
            self._publish(row, "finished")
        return row
