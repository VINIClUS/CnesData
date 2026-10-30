"""Regressões públicas do Gate com entradas sintéticas e nenhum Docker real."""

from __future__ import annotations

import json
import signal
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pytest
from processor_container_support import IMAGE_FORMAT, Gate
from processor_gate_unit_evidence import UNIT_MARKER, unit_evidence

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

type Harness = tuple[Gate, Mock, Path]
type Observation = tuple[dict[str, Any] | None, Exception | None]


def _router(
    environment: dict[str, str], run: Mock
) -> Callable[..., subprocess.CompletedProcess[str]]:
    output = Path(environment["CNES_PROCESSOR_RUN_DIR"])
    record = json.loads(Path(environment["CNES_PROCESSOR_IMAGE_EVIDENCE"]).read_text())
    prefix = ["/usr/bin/docker", "--config", str(output / "docker-config"), "--context", "default"]
    label = f"label=io.cnesdata.r4.run={record['run_id']}"
    responses = {
        (
            "context",
            "inspect",
            "default",
            "--format",
            "{{json .Endpoints.docker.Host}}",
        ): json.dumps("unix:///var/run/docker.sock"),
        (
            "image",
            "inspect",
            "--format",
            IMAGE_FORMAT,
            environment["CNES_PROCESSOR_IMAGE_ID"],
        ): json.dumps({"Id": record["image"]["id"], "Os": "linux", "Architecture": "amd64"}),
        ("ps", "-aq", "--filter", label): "",
        ("volume", "ls", "-q", "--filter", label): "",
    }

    def route(argv: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert argv[:5] == prefix
        arguments = tuple(argv[5:])
        if arguments in (("container", "inspect", "owned"), ("volume", "inspect", "owned")):
            return run.return_value
        assert arguments in responses, f"unit_fixture_unexpected_docker_argv={arguments!r}"
        return subprocess.CompletedProcess(argv, 0, responses[arguments], "")

    return route


def _close(driver: Gate, previous: dict[signal.Signals, Any]) -> None:
    driver.close()
    assert not driver.config.exists()
    assert all(signal.getsignal(kind) == handler for kind, handler in previous.items())
    ledger = json.loads((driver.output / "ledger.json").read_text())
    assert ledger["cleanup"] == {
        "errors": [],
        "containers": [],
        "volumes": [],
        "docker_config_absent": True,
    }
    (driver.output / "unit-cleanup.json").write_text(
        json.dumps({"config_absent": True, "signals_restored": True, "unit_fixture_only": True})
    )


@pytest.fixture
def gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Generator[Harness]:
    root = tmp_path / "unit-fixture-only"
    environment = unit_evidence(root)
    assert (root / "UNIT_FIXTURE_ONLY.txt").read_text() == UNIT_MARKER
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    run = Mock(spec=subprocess.run)
    run.side_effect = _router(environment, run)
    monkeypatch.setattr(subprocess, "run", run)
    previous = {kind: signal.getsignal(kind) for kind in (signal.SIGTERM, signal.SIGINT)}
    driver = Gate()
    try:
        assert driver.build_hash == environment["CNES_PROCESSOR_BUILD_SHA256"]
        assert driver.probe == Path(__file__).with_name("processor_container_probe.py").read_bytes()
        assert not driver.failed
        assert run.call_count == 2
        yield driver, run, driver.output
    finally:
        _close(driver, previous)


def _reply(harness: Harness, code: int, streams: tuple[str, str]) -> None:
    harness[1].return_value = subprocess.CompletedProcess(
        ["/usr/bin/docker"], code, streams[0], streams[1]
    )


def _inspect(harness: Harness, kind: str, cleanup: bool = False) -> Observation:
    try:
        return harness[0].inspect("owned", kind, cleanup), None
    except Exception as error:
        return None, error


def _journal(harness: Harness, kind: str) -> None:
    driver, run, output = harness
    arguments = [kind, "inspect", "owned"]
    rows = [
        json.loads(line) for line in (output / "docker-commands.jsonl").read_text().splitlines()
    ]
    observed = [row for row in rows if row["argv"][5:] == arguments]
    assert len(observed) == 2
    assert observed[0]["event"] == "started"
    assert observed[1]["event"] == "finished"
    finished = observed[1]
    assert finished["code"] == run.return_value.returncode
    assert finished["stdout"] == run.return_value.stdout
    assert finished["stderr"] == run.return_value.stderr
    assert finished["argv"][2] == str(driver.config)
    assert (driver.config / "config.json").read_bytes() == b"{}\n"
    ledger = json.loads((output / "ledger.json").read_text())
    recorded = [row for row in ledger["commands"] if row["argv"][5:] == arguments]
    assert recorded == [{key: value for key, value in finished.items() if key != "event"}]


def _runtime_error(observation: Observation) -> RuntimeError:
    error = observation[1]
    assert isinstance(error, RuntimeError)
    assert str(error).startswith("setup_error")
    return error


@pytest.mark.parametrize("kind", ["container", "volume"])
@pytest.mark.parametrize(
    "stdout",
    [
        pytest.param("[]", id="vazio"),
        pytest.param('[{"Name":"owned"},{"Name":"other"}]', id="multiplo"),
        pytest.param("{", id="json-invalido"),
    ],
)
def test_inspect_normal_rejeita_saida_invalida_e_marca_falha(
    gate: Harness, kind: str, stdout: str
) -> None:
    _reply(gate, 0, (stdout, ""))
    observed = _inspect(gate, kind)
    _journal(gate, kind)
    _runtime_error(observed)
    assert gate[0].failed


@pytest.mark.parametrize("kind", ["container", "volume"])
def test_inspect_normal_preserva_objeto_unico(gate: Harness, kind: str) -> None:
    expected = {"Name": "owned", "Labels": {"unit_fixture": "only"}}
    _reply(gate, 0, (json.dumps([expected]), ""))
    observed = _inspect(gate, kind)
    _journal(gate, kind)
    assert observed == (expected, None)
    assert not gate[0].failed


@pytest.mark.parametrize("kind", ["container", "volume"])
def test_inspect_normal_rejeita_ausencia_e_marca_falha(gate: Harness, kind: str) -> None:
    _reply(gate, 1, ("[]", f"Error: No such {kind}: owned"))
    observed = _inspect(gate, kind)
    _journal(gate, kind)
    assert str(_runtime_error(observed)) == "setup_error reason=docker_exit_1"
    assert gate[0].failed


@pytest.mark.parametrize("kind", ["container", "volume"])
def test_inspect_cleanup_admite_ausencia_apos_deadline(gate: Harness, kind: str) -> None:
    gate[0].limit = 0
    gate[0].active_deadline = 0
    _reply(gate, 1, ("[]", f"Error: No such {kind}: owned"))
    observed = _inspect(gate, kind, cleanup=True)
    _journal(gate, kind)
    assert observed == ({}, None)
    assert not gate[0].failed
    assert gate[1].call_args.kwargs["timeout"] == 5


def test_inspect_normal_respeita_deadline_ativo(gate: Harness) -> None:
    gate[0].active_deadline = time.monotonic() + 10
    expected = {"Name": "owned"}
    _reply(gate, 0, (json.dumps([expected]), ""))
    observed = _inspect(gate, "container")
    _journal(gate, "container")
    assert observed == (expected, None)
    assert 0 < gate[1].call_args.kwargs["timeout"] <= 10
    assert not gate[0].failed


def test_inspect_normal_expirado_nao_executa_comando(gate: Harness) -> None:
    driver, run, output = gate
    driver.limit = 0
    _reply(gate, 0, ('[{"Name":"owned"}]', ""))
    before = (run.call_count, (output / "docker-commands.jsonl").read_text())
    observed = _inspect(gate, "container")
    assert (run.call_count, (output / "docker-commands.jsonl").read_text()) == before
    assert str(_runtime_error(observed)) == "setup_error reason=gate_deadline"
    assert not driver.failed
