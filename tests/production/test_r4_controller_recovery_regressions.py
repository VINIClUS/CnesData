"""Regressões públicas dos seis achados da primeira revisão CODE R4."""

from __future__ import annotations

import json
from typing import Any

import pytest
from r4_controller_regression_support import (
    CHILD_STDERR,
    CHILD_STDOUT,
    SENTINEL,
    Observer,
    inode,
    owned_bytes,
)
from r4_controller_unit_support import ANON, CID, Trial, assert_configs_absent, trial

__all__ = ["trial"]


@pytest.mark.parametrize(
    "case", ["original-estavel", "original-substituido", "recovery-estavel", "recovery-substituido"]
)
def test_fecha_apenas_config_do_inode_vinculado(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    role, mode = case.split("-", 1)
    observer = Observer(
        trial, monkeypatch, {"kind": "config", "role": role, "swap": mode != "estavel"}
    )
    result = trial.invoke()
    observer.record("public_result", result)
    assert observer.config_hit, "config_swap_schedule_not_reached"
    if mode == "estavel":
        assert result.get("status") == "CLOSED"
        assert_configs_absent(trial)
        return
    hook_index = next(
        index for index, row in enumerate(observer.records) if row["event"] == "config_open_hook"
    )
    attempted = [
        row["parent_inode"]
        for row in observer.records[hook_index + 1 :]
        if row["event"] == "unlink_attempt" and row["path"] == str(observer.config / "config.json")
    ]
    assert observer.replacement_inode not in attempted, "replacement_inode_unlinked"
    assert result.get("status") == "HELD"
    assert inode(observer.config) == observer.replacement_inode
    assert owned_bytes(trial.root, observer.config / "config.json") == b"{}\n"
    parked = trial.root / "parked-original-config"
    assert inode(parked) == observer.original_inode
    assert owned_bytes(trial.root, parked / "config.json") == b"{}\n"


@pytest.mark.parametrize("case", ["eventos-ausentes", "eventos-vazios"])
def test_recusa_transporte_sem_prefixo_comprometido(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    observer = Observer(trial, monkeypatch, {})
    raw = observer.supervisor / "docker-commands.jsonl"
    started = {
        "event": "started",
        "argv": [
            "/usr/bin/docker",
            "--config",
            str(trial.root / "recovery-config"),
            "--context",
            "default",
            "context",
            "inspect",
            "default",
        ],
    }
    original = (json.dumps(started) + "\n").encode()
    raw.write_bytes(original)
    events = observer.supervisor / "events.jsonl"
    if case == "eventos-vazios":
        events.write_bytes(b"")
    result = trial.invoke()
    observer.record("public_result", result)
    assert not observer.attempts("dispatch_attempt"), "dispatch_with_missing_committed_history"
    assert result.get("status") == "HELD"
    assert owned_bytes(trial.root, raw) == original
    assert not (observer.supervisor / "checkpoint.json").exists(), "replacement_seed_created"
    assert not events.exists() if case == "eventos-ausentes" else events.read_bytes() == b""


def test_inicializa_journal_vazio_com_temporario_abandonado(
    trial: Trial, monkeypatch: pytest.MonkeyPatch
) -> None:
    observer = Observer(trial, monkeypatch, {})
    (observer.supervisor / "docker-commands.jsonl").write_bytes(b"")
    (observer.supervisor / "events.jsonl").write_bytes(b"")
    (observer.supervisor / "checkpoint.next").write_bytes(b"ABANDONED_NOT_AUTHORITY\n")
    result = trial.invoke()
    observer.record("public_result", result)
    assert result.get("status") == "CLOSED"
    assert observer.attempts("dispatch_attempt")
    assert_configs_absent(trial)
    checkpoint = json.loads(owned_bytes(trial.root, observer.supervisor / "checkpoint.json"))
    assert checkpoint["schema_version"] == "cnesdata.r4.checkpoint.v1"


@pytest.mark.parametrize("variant", ["estavel", "symlink", "arquivo-substituido"])
def test_preserva_destino_do_journal_na_abertura(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    observer = Observer(trial, monkeypatch, {"kind": "journal", "variant": variant})
    journal = observer.supervisor / "docker-commands.jsonl"
    sentinel = trial.root / "append-sentinel"
    journal.write_bytes(b"")
    sentinel.write_bytes(SENTINEL)
    result = trial.invoke()
    observer.record("public_result", result)
    assert observer.journal_hit, "journal_swap_schedule_not_reached"
    if variant == "estavel":
        assert result.get("status") == "CLOSED"
        assert_configs_absent(trial)
        return
    target = sentinel if variant == "symlink" else journal
    assert owned_bytes(trial.root, target) == SENTINEL, "replacement_modified_at_raw_append"
    assert result.get("status") == "HELD"
    assert not observer.attempts("dispatch_attempt"), "dispatch_after_journal_replacement"
    assert journal.is_symlink() == (variant == "symlink")


@pytest.mark.parametrize("case", ["sem-consumo", "esgotado", "saldo-fracionario"])
def test_respeita_saldo_apos_started_duravel(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = 898
    delay = {"sem-consumo": 0.0, "esgotado": 2.1, "saldo-fracionario": 1.75}[case]
    observer = Observer(trial, monkeypatch, {"kind": "budget", "delay": delay})
    result = trial.invoke()
    observer.record("public_result", result)
    assert observer.budget_hit, "started_fence_schedule_not_reached"
    removals = [
        row
        for row in observer.attempts("dispatch_attempt")
        if row["args"] == ["rm", "--force", CID]
    ]
    if case == "esgotado":
        assert not removals, "dispatch_after_started_exhausted_budget"
        assert result.get("status") == "HELD"
        assert CID in trial.objects
        assert ANON in trial.objects
        return
    maximum = 0.25 if case == "saldo-fracionario" else 2.0
    assert removals, "expected_removal_not_attempted"
    assert all(0 < row["timeout"] <= maximum for row in removals), "stale_timeout_after_started"
    assert result.get("status") == "CLOSED"
    assert_configs_absent(trial)


@pytest.mark.parametrize("outcome", ["timeout", "saida-17"])
def test_recupera_reserva_apos_resultado_invalido_do_worker(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = 599
    trial.child_duration = 2 if outcome == "timeout" else 0.25
    observer = Observer(trial, monkeypatch, {"outcome": outcome})
    result = trial.invoke("supervise")
    observer.record("public_result", result)
    assert observer.attempts("child_wait_attempt"), "terminal_schedule_not_reached"
    assert result.get("status") == "HELD"
    assert CID not in trial.objects, "reserved_recovery_not_performed"
    assert ANON not in trial.objects, "reserved_volume_recovery_not_performed"
    assert_configs_absent(trial)
    terminal: dict[str, Any] = result.get("child_outcome", {})
    assert terminal.get("kind") == ("timeout" if outcome == "timeout" else "nonzero")
    assert terminal.get("stdout") == CHILD_STDOUT.decode()
    assert terminal.get("stderr") == CHILD_STDERR.decode()
    if outcome == "timeout":
        assert terminal.get("timeout_seconds") == 1
        assert "TimeoutExpired" in terminal.get("error", "")
    else:
        assert terminal.get("returncode") == 17
    history = observer.events()
    assert any(
        row.get("snapshot", {}).get("child_outcome") == terminal
        or row.get("payload", {}).get("child_outcome") == terminal
        for row in history
    ), "terminal_not_durable"
    assert not any(row.get("kind") == "closed" for row in history), "false_closed_after_child_error"


@pytest.mark.parametrize("guard", ["identidade", "saldo"])
def test_nao_recupera_sem_prova_apos_timeout(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, guard: str
) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = 599
    trial.child_duration = 2
    observer = Observer(trial, monkeypatch, {"outcome": "timeout", "guard": guard})
    result = trial.invoke("supervise")
    observer.record("public_result", result)
    assert observer.attempts("child_timeout"), "timeout_control_schedule_not_reached"
    assert observer.guard == guard
    assert result.get("status") == "HELD"
    assert not observer.attempts("dispatch_attempt"), "cleanup_without_stop_or_budget_proof"
    assert not observer.attempts("signal_attempt"), "signal_without_identity_or_budget"
    assert CID in trial.objects
    assert ANON in trial.objects
    assert (trial.root / "runtime/docker-config/config.json").is_file()
    assert (trial.root / "recovery-config/config.json").is_file()


def test_supervisao_regular_preserva_cleanup(trial: Trial, monkeypatch: pytest.MonkeyPatch) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = 599
    observer = Observer(trial, monkeypatch, {})
    result = trial.invoke("supervise")
    observer.record("public_result", result)
    assert result.get("status") == "CLOSED"
    assert observer.attempts("child_wait_returned")[-1]["returncode"] == 0
    assert CID not in trial.objects
    assert ANON not in trial.objects
    assert_configs_absent(trial)


@pytest.mark.parametrize(
    "case",
    [
        "sem-runtime",
        "sem-ledger",
        "sem-journal",
        "sem-recovery-config",
        "paths-lista",
        "paths-nulo",
    ],
)
def test_autoridade_malformada_retorna_held(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    observer = Observer(trial, monkeypatch, {})
    if case.startswith("sem-"):
        key = case.removeprefix("sem-").replace("-", "_")
        trial.authority["paths"].pop(key)
    else:
        trial.authority["paths"] = [] if case == "paths-lista" else None
    escaped, result = None, {}
    try:
        result = trial.invoke()
    except KeyError as error:
        escaped = repr(error)
    observer.record("malformed_authority_result", {"escaped": escaped, "result": result})
    assert escaped is None, "authority_key_error_escaped_public_interface"
    assert result.get("status") == "HELD"
    assert not observer.attempts("dispatch_attempt")
    assert not observer.attempts("popen_attempt")
