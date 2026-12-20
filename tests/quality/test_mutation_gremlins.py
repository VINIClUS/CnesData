"""Adapter do gremlins: relatório JSON v0.9 vira score de mutação por pacote Go."""

from __future__ import annotations

import io
import json

import pytest

from scripts.quality.adapters.gremlins import GremlinsError, main, score_lines

_MODULE = "github.com/cnesdata/dumpagent"


def _report(*mutations: tuple[str, str]) -> str:
    by_file: dict[str, list[dict[str, str]]] = {}
    for package, status in mutations:
        by_file.setdefault(f"{package}.go", []).append(
            {"package": f"{_MODULE}/{package}", "status": status}
        )
    files = [{"file_name": name, "mutations": items} for name, items in by_file.items()]
    return json.dumps({"schema_version": 1, "go_module": _MODULE, "files": files})


def test_score_conta_killed_e_timeouts_sobre_testaveis_e_nao_cobertos() -> None:
    report = _report(
        ("internal/writer", "KILLED"),
        ("internal/writer", "TIMED OUT"),
        ("internal/writer", "RUN TIMED OUT"),
        ("internal/writer", "LIVED"),
        ("internal/writer", "NOT COVERED"),
        ("internal/writer", "LIVED"),
        ("internal/writer", "NOT VIABLE"),
        ("internal/writer", "SKIPPED"),
    )

    lines = score_lines(report, "apps/dump_agent_go")

    assert lines == [f"apps/dump_agent_go/internal/writer::gremlins::{_MODULE}/internal/writer 50"]


def test_um_score_por_pacote_em_ordem() -> None:
    report = _report(
        ("internal/writer", "LIVED"),
        ("internal/apiclient", "KILLED"),
        ("internal/apiclient", "KILLED"),
        ("internal/apiclient", "LIVED"),
    )

    lines = score_lines(report, "apps/dump_agent_go")

    assert lines == [
        f"apps/dump_agent_go/internal/apiclient::gremlins::{_MODULE}/internal/apiclient 66.67",
        f"apps/dump_agent_go/internal/writer::gremlins::{_MODULE}/internal/writer 0",
    ]


def test_pacote_so_com_mutantes_inviaveis_nao_gera_score() -> None:
    report = _report(("internal/writer", "NOT VIABLE"), ("internal/apiclient", "KILLED"))

    lines = score_lines(report, "apps/dump_agent_go")

    assert lines == [
        f"apps/dump_agent_go/internal/apiclient::gremlins::{_MODULE}/internal/apiclient 100"
    ]


@pytest.mark.parametrize("status", ["ERRORED", "FLAKY", "RUNNABLE"])
def test_recusa_execucao_incompleta(status: str) -> None:
    with pytest.raises(GremlinsError, match="gremlins_incomplete"):
        score_lines(_report(("internal/writer", status)), "apps/dump_agent_go")


def test_recusa_status_desconhecido() -> None:
    with pytest.raises(GremlinsError, match="gremlins_status_unknown"):
        score_lines(_report(("internal/writer", "VIVO")), "apps/dump_agent_go")


def test_recusa_pacote_fora_do_modulo() -> None:
    report = json.loads(_report(("internal/writer", "KILLED")))
    report["files"][0]["mutations"][0]["package"] = "example.com/outro/writer"

    with pytest.raises(GremlinsError, match="gremlins_foreign_package"):
        score_lines(json.dumps(report), "apps/dump_agent_go")


@pytest.mark.parametrize("schema_version", [None, 2])
def test_recusa_schema_de_relatorio_diferente(schema_version: int | None) -> None:
    report = json.loads(_report(("internal/writer", "KILLED")))
    report["schema_version"] = schema_version

    with pytest.raises(GremlinsError, match="gremlins_schema"):
        score_lines(json.dumps(report), "apps/dump_agent_go")


def test_recusa_relatorio_sem_mutantes() -> None:
    with pytest.raises(GremlinsError, match="gremlins_no_mutants"):
        score_lines(_report(), "apps/dump_agent_go")


def test_cli_le_relatorio_da_entrada_padrao(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(_report(("internal/writer", "KILLED"))))

    assert main(["--module-dir", "apps/dump_agent_go"]) == 0
    assert capsys.readouterr().out == (
        f"apps/dump_agent_go/internal/writer::gremlins::{_MODULE}/internal/writer 100\n"
    )


def test_cli_sai_2_com_relatorio_invalido(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(_report(("internal/writer", "ERRORED"))))

    assert main(["--module-dir", "apps/dump_agent_go"]) == 2
    assert "gremlins_incomplete" in caplog.text
