"""Calibrações independentes das fronteiras e atribuição terminal de recuperação."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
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
    worker = [sys.executable, "-I", "-B", str(Path(__file__).with_name("r4_controller.py"))]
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
