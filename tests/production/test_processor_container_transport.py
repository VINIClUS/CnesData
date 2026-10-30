"""Regressões do transporte Docker sem daemon ou bootstrap de imagem."""

from __future__ import annotations

import json
import subprocess
from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest
from processor_container_support import DockerTransport

if TYPE_CHECKING:
    from pathlib import Path

type Harness = tuple[DockerTransport, Mock, Path]
type Reply = tuple[str, int, str, str]
SOCKET = "dial unix /var/run/docker.sock: connect: no such file or directory"
CONTEXT = (
    'context "gone": context not found: open contexts/gone/meta.json: no such file or directory'
)


@pytest.fixture
def transport(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:
    config = tmp_path / "docker-config"
    config.mkdir()
    (config / "config.json").write_text("{}\n")
    journal = tmp_path / "commands.jsonl"
    run = Mock(spec=subprocess.run)
    monkeypatch.setattr(subprocess, "run", run)
    return DockerTransport(config, journal), run, journal


def _reply(harness: Harness, code: int, streams: tuple[str, str]) -> DockerTransport:
    driver, run, _ = harness
    run.return_value = subprocess.CompletedProcess(
        args=["/usr/bin/docker"], returncode=code, stdout=streams[0], stderr=streams[1]
    )
    return driver


def _journal(path: Path, code: int, streams: tuple[str, str]) -> None:
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert rows[0]["event"] == "started"
    assert rows[-1]["event"] == "finished"
    assert rows[-1]["code"] == code
    assert rows[-1]["stdout"] == streams[0]
    assert rows[-1]["stderr"] == streams[1]
    assert rows[-1]["argv"][:5] == [
        "/usr/bin/docker",
        "--config",
        str(path.parent / "docker-config"),
        "--context",
        "default",
    ]


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(("container", 1, "", SOCKET), id="socket-ausente"),
        pytest.param(("volume", 1, "", CONTEXT), id="contexto-ausente"),
        pytest.param(("container", 1, "[]\n", "permission denied"), id="permissao"),
        pytest.param(("container", 1, "[]\n", "Error: No such container: other"), id="outro-nome"),
        pytest.param(("container", 1, "[]\n", "Error: No such volume: owned"), id="outro-tipo"),
        pytest.param(("volume", 1, "[]\n", "Error: No such object: owned"), id="objeto-generico"),
        pytest.param(
            ("container", 1, "[]\n", "Error: No such container: owned\n" + SOCKET),
            id="diagnostico-misto",
        ),
        pytest.param(("container", 2, "[]\n", "Error: No such container: owned"), id="rc2"),
        pytest.param(
            (
                "container",
                1,
                '[{"Name":"owned","Labels":{"io.cnesdata.r4.run":"example"}}]',
                "Error: No such container: owned",
            ),
            id="container-ausente-com-objeto",
        ),
        pytest.param(
            (
                "volume",
                1,
                '[{"Name":"owned","Labels":{"io.cnesdata.r4.run":"example"}}]',
                "Error: No such volume: owned",
            ),
            id="volume-ausente-com-objeto",
        ),
    ],
)
def test_inspect_rejeita_incerteza_sem_declarar_ausencia(transport: Harness, reply: Reply) -> None:
    kind, code, stdout, stderr = reply
    driver = _reply(transport, code, (stdout, stderr))
    try:
        with pytest.raises(RuntimeError, match="setup_error"):
            driver.inspect("owned", kind, 5)
    finally:
        _journal(transport[2], code, (stdout, stderr))


@pytest.mark.parametrize(
    "case",
    [
        pytest.param((["ps", "-aq"], SOCKET), id="ps-socket"),
        pytest.param((["volume", "ls", "-q"], CONTEXT), id="volume-ls-contexto"),
        pytest.param((["rm", "--force", "owned"], "Error: No such container: owned"), id="rm"),
        pytest.param((["volume", "rm", "owned"], "Error: No such volume: owned"), id="volume-rm"),
        pytest.param((["ps", "-aq"], "permission denied"), id="ps-permissao"),
    ],
)
def test_comando_cleanup_exige_rc_zero(
    transport: Harness,
    case: tuple[list[str], str],
) -> None:
    arguments, stderr = case
    driver = _reply(transport, 1, ("", stderr))
    try:
        with pytest.raises(RuntimeError, match="setup_error"):
            driver.command(arguments, 5, cleanup=True)
    finally:
        _journal(transport[2], 1, ("", stderr))


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(("container", 1, "[]\n", "Error: No such container: owned"), id="container"),
        pytest.param(
            ("container", 1, "", "Error response from daemon: No such container: owned"),
            id="container-daemon",
        ),
        pytest.param(("volume", 1, "[]\n", "Error: No such volume: owned"), id="volume"),
        pytest.param(
            ("volume", 1, "", "Error response from daemon: No such volume: owned"),
            id="volume-daemon",
        ),
        pytest.param(
            ("volume", 1, "[]\n", "Error response from daemon: get owned: no such volume"),
            id="volume-get",
        ),
    ],
)
def test_inspect_admite_apenas_ausencia_tipificada_exata(transport: Harness, reply: Reply) -> None:
    kind, code, stdout, stderr = reply
    driver = _reply(transport, code, (stdout, stderr))
    assert driver.inspect("owned", kind, 5) == {}
    _journal(transport[2], code, (stdout, stderr))


@pytest.mark.parametrize("stdout", ["", "[]", "[{}, {}]", "[null]", "[7]", "[{}]"])
def test_inspect_rc_zero_exige_objeto_unico_valido(transport: Harness, stdout: str) -> None:
    driver = _reply(transport, 0, (stdout, ""))
    try:
        with pytest.raises(RuntimeError, match="setup_error"):
            driver.inspect("owned", "container", 5)
    finally:
        _journal(transport[2], 0, (stdout, ""))


@pytest.mark.parametrize("stdout", ["", "abc\ndef\n"])
def test_inventario_rc_zero_preserva_stdout(transport: Harness, stdout: str) -> None:
    driver = _reply(transport, 0, (stdout, ""))
    assert driver.command(["ps", "-aq"], 5, cleanup=True) == stdout
    _journal(transport[2], 0, (stdout, ""))


@pytest.mark.parametrize("kind", ["container", "volume"])
def test_inspect_rc_zero_preserva_objeto_real(transport: Harness, kind: str) -> None:
    observed = {"Name": "owned", "Labels": {"io.cnesdata.r4.run": "example"}}
    stdout = json.dumps([observed])
    driver = _reply(transport, 0, (stdout, ""))
    assert driver.inspect("owned", kind, 5) == observed
    _journal(transport[2], 0, (stdout, ""))


@pytest.mark.parametrize("error", [subprocess.TimeoutExpired("docker", 5), OSError("transport")])
def test_falha_de_transporte_preserva_erro_no_journal(transport: Harness, error: Exception) -> None:
    driver, run, journal = transport
    run.side_effect = error
    with pytest.raises(RuntimeError, match="setup_error reason=docker_command"):
        driver.command(["ps", "-aq"], 5, cleanup=True)
    rows = [json.loads(line) for line in journal.read_text().splitlines()]
    assert rows[-1]["event"] == "finished"
    assert rows[-1]["error"] == repr(error)


def test_recorder_persiste_inicio_e_resultado_no_ledger(transport: Harness) -> None:
    _reply(transport, 0, ("owned\n", ""))
    journal = transport[2]
    ledger = journal.parent / "ledger.json"
    recorded = []

    def record(row: dict[str, object]) -> None:
        recorded.append(dict(row))
        ledger.write_text(json.dumps(recorded))

    driver = DockerTransport(journal.parent / "docker-config", journal, record)
    assert driver.command(["ps", "-aq"], 5, cleanup=True) == "owned\n"
    rows = json.loads(ledger.read_text())
    assert len(rows) == 2
    assert "code" not in rows[0]
    assert rows[1]["code"] == 0
    assert rows[1]["stdout"] == "owned\n"
