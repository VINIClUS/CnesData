"""Grupos inertes próprios com encerramento e observação independentes."""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from r4_controller_unit_support import (
    CHILD,
    REAL_READ,
    ProcRouter,
    Trial,
    _forbid,
    _route_proc,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

PARENT = (
    "import subprocess,sys,time\n"
    f"child=subprocess.Popen([sys.executable,'-I','-B','-c',{CHILD!r}])\n"
    "sys.stdout.write(str(child.pid)+'\\n');sys.stdout.flush()\n"
    "try: time.sleep(4)\n"
    "finally:\n child.terminate()\n child.wait(timeout=.5)\n"
)
REAL_POPEN, REAL_KILLPG, REAL_GETPGID = subprocess.Popen, os.killpg, os.getpgid
REAL_MONOTONIC, REAL_SLEEP = time.monotonic, time.sleep
INERT_SESSIONS: list[int] = []


def _identity(pid: int) -> str:
    return REAL_READ(Path(f"/proc/{pid}/stat")).rsplit(")", 1)[1].split()[19]


@dataclass
class OwnedGroup:
    process: Any
    members: dict[int, str]

    def signal(self, pgid: int, signum: int) -> None:
        assert pgid == self.process.pid
        assert signum in {signal.SIGINT, signal.SIGTERM, signal.SIGKILL}
        live = []
        for pid, ticks in self.members.items():
            try:
                assert _identity(pid) == ticks
                assert REAL_GETPGID(pid) == pgid
                live.append(pid)
            except (ProcessLookupError, FileNotFoundError):
                continue
        if live:
            REAL_KILLPG(pgid, signum)

    def close(self, root: Path) -> None:
        if len(self.members) == 1:
            assert _identity(self.process.pid) == self.members[self.process.pid]
            path = Path(f"/proc/{self.process.pid}/task/{self.process.pid}/children")
            children = [int(pid) for pid in REAL_READ(path).split()]
            assert len(children) <= 1
            for pid in children:
                assert REAL_GETPGID(pid) == self.process.pid
                self.members[pid] = _identity(pid)
        self.signal(self.process.pid, signal.SIGINT)
        try:
            self.process.wait(timeout=0.6)
        except subprocess.TimeoutExpired:
            self.signal(self.process.pid, signal.SIGKILL)
            self.process.wait(timeout=0.3)
        deadline = REAL_MONOTONIC() + 0.5
        inventory = self.inventory()
        while any(row["state"] not in {"absent", "Z"} for row in inventory):
            assert REAL_MONOTONIC() < deadline, "inert_members_still_live"
            self.signal(self.process.pid, signal.SIGKILL)
            REAL_SLEEP(0.01)
            inventory = self.inventory()
        (root / "inert-cleanup.json").write_text(
            json.dumps({"parent_reaped": True, "members": inventory})
        )

    def inventory(self) -> list[dict[str, Any]]:
        rows = []
        for pid, ticks in self.members.items():
            try:
                stat = REAL_READ(Path(f"/proc/{pid}/stat")).rsplit(")", 1)[1].split()
                assert stat[19] == ticks, "inert_pid_replaced"
                rows.append({"pid": pid, "start_ticks": ticks, "state": stat[0]})
            except FileNotFoundError:
                rows.append({"pid": pid, "start_ticks": ticks, "state": "absent"})
        return rows


@pytest.fixture
def inert_group(trial: Trial, monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    assert len(INERT_SESSIONS) < 2, "inert_session_budget_exhausted"
    process = REAL_POPEN(
        [sys.executable, "-I", "-B", "-c", PARENT],
        start_new_session=True,
        env={"PATH": "/usr/bin:/bin"},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    INERT_SESSIONS.append(process.pid)
    owner = OwnedGroup(process, {process.pid: _identity(process.pid)})
    try:
        assert process.stdout is not None
        assert select.select([process.stdout], [], [], 1)[0], "inert_child_handshake_timeout"
        child = int(process.stdout.readline())
        assert REAL_GETPGID(child) == process.pid
        owner.members[child] = _identity(child)
    except BaseException:
        owner.close(trial.root)
        raise
    try:
        group = {
            "pid": process.pid,
            "pgid": REAL_GETPGID(process.pid),
            "start_ticks": owner.members[process.pid],
            "boot_id": REAL_READ(Path("/proc/sys/kernel/random/boot_id")).strip(),
        }
        _bind_clock(trial, group, monkeypatch)
        monkeypatch.setattr(os, "killpg", owner.signal)
        monkeypatch.setattr(
            os, "getpgid", lambda pid: REAL_GETPGID(pid) if pid in owner.members else _forbid(pid)
        )
        _route_proc(ProcRouter(trial, owner.members), monkeypatch)
        monkeypatch.setattr(os, "kill", _forbid)
        monkeypatch.setattr(subprocess, "Popen", _forbid)
        yield {**group, "process": process, "members": owner.members}
    finally:
        owner.close(trial.root)


def _bind_clock(trial: Trial, group: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    account = trial.authority["accounting"]
    observed = REAL_MONOTONIC()
    offset = observed - account["last_monotonic"]
    deadlines = {key: value + offset for key, value in account["id_deadlines"].items()}
    account.update(boot_id=group["boot_id"], last_monotonic=observed, id_deadlines=deadlines)
    for row in trial.ledger["containers"]:
        row["deadline"] += offset
    trial.clock = observed
    trial.authority["process"] = {**group, "stopped": False}
    monkeypatch.setattr(time, "monotonic", REAL_MONOTONIC)
    assert account["boot_id"] == trial.authority["process"]["boot_id"]
    assert account["boot_id"] == REAL_READ(Path("/proc/sys/kernel/random/boot_id")).strip()
    assert account["last_monotonic"] <= REAL_MONOTONIC()
    assert all(row["deadline"] == deadlines[row["id"]] for row in trial.ledger["containers"])
    (trial.root / "inert-authority-bindings.json").write_text(
        json.dumps({"process": group, "accounting": account, "clock_source": "real_monotonic"})
    )
