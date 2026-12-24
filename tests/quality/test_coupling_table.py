"""Tabela de acoplamento (Ca, Ce, I, A, D) por componente."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.quality.fitness.abstractness import Units
from scripts.quality.fitness.coupling_table import (
    Coupling,
    coupling_rows,
    distance,
    table_row,
)
from scripts.quality.fitness.metrics import Graph

_ROOT = Path(__file__).resolve().parents[2]
_PACKAGES = frozenset({"a", "a.b", "c", "solto"})
_PKG = "packages/cpl/src/qltcpl"


def test_conta_modulos_distintos_de_fora_e_de_dentro_e_nao_pares_de_import() -> None:
    edges = {("a.x", "c.y"), ("a.x", "c.z"), ("a.w", "c.y"), ("c.y", "a.b.m"), ("c.y", "c.z")}

    rows = coupling_rows(Graph(_PACKAGES, frozenset(edges)))

    assert rows == [
        ("a", Coupling(ca=0, ce=2)),
        ("a.b", Coupling(ca=1, ce=0)),
        ("c", Coupling(ca=2, ce=1)),
        ("solto", Coupling(ca=0, ce=0)),
    ]


def test_init_que_reexporta_o_proprio_subpacote_nao_conta() -> None:
    rows = dict(coupling_rows(Graph(_PACKAGES, frozenset({("a", "a.b.m"), ("a", "c.y")}))))

    assert rows["a"] == Coupling(ca=0, ce=1)
    assert rows["a.b"] == Coupling(ca=0, ce=0)
    assert rows["c"] == Coupling(ca=1, ce=0)


def test_instabilidade_e_ce_sobre_o_total_e_indefinida_sem_acoplamento() -> None:
    assert Coupling(ca=2, ce=1).instability == pytest.approx(1 / 3)
    assert Coupling(ca=0, ce=3).instability == pytest.approx(1)
    assert Coupling(ca=0, ce=0).instability is None


def test_distancia_e_o_desvio_da_sequencia_principal() -> None:
    assert distance(Coupling(ca=3, ce=1), Units(abstract=1, concrete=3)) == pytest.approx(0.5)
    assert distance(Coupling(ca=0, ce=0), Units(concrete=1)) is None
    assert distance(Coupling(ca=1, ce=0), Units()) is None


def test_linha_mostra_traco_no_que_e_indefinido() -> None:
    assert table_row("a", Coupling(ca=1, ce=0), Units()) == "| `a` | 1 | 0 | 0.00 | - | - |\n"


def _git(repo: Path, *args: str) -> str:
    identity = ("-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false")
    return subprocess.run(  # noqa: S603 - git do PATH em repo temporário
        ["git", *identity, *args],  # noqa: S607
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _table(repo: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "scripts.quality.fitness.coupling_table"],
        cwd=repo,
        env={**os.environ, "PYTHONPATH": str(_ROOT)},
        capture_output=True,
        text=True,
        check=False,
    )


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    for package in ("", "/a", "/b"):
        _write(repo / f"{_PKG}{package}/__init__.py", "")
    _write(repo / f"{_PKG}/a/x.py", "from qltcpl.b.y import Y\n\nX = Y\n")
    _write(repo / f"{_PKG}/b/y.py", "Y = 1\n\n\ndef f() -> int:\n    return Y\n")
    _git(repo, "init", "-q")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "codigo")
    return repo


def test_tabela_nao_muda_com_commit_que_nao_toca_o_codigo(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    first = _table(repo)
    source = _git(repo, "rev-parse", "HEAD")
    _write(repo / "docs/tabela.md", first.stdout)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "docs")

    second = _table(repo)

    assert first.returncode == 0, first.stderr
    assert f"`{source}`" in first.stdout
    assert "| `qltcpl.a` | 0 | 1 | 1.00 | - | - |\n" in first.stdout
    assert "| `qltcpl.b` | 1 | 0 | 0.00 | 0.00 | 1.00 |\n" in first.stdout
    assert second.stdout == first.stdout


def test_codigo_nao_commitado_e_recusado_porque_o_commit_de_origem_mentiria(
    tmp_path: Path,
) -> None:
    repo = _repo(tmp_path)
    _write(repo / f"{_PKG}/b/novo.py", "from qltcpl.a.x import X\n")

    result = _table(repo)

    assert result.returncode == 2
    assert result.stdout == ""
    assert f"coupling_uncommitted_source path={_PKG}/b/novo.py" in result.stderr
