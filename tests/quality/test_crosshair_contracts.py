"""CrossHair real: acha contrato violado semeado e analisa todo alvo contratado do domínio."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from hypothesis import settings

from scripts.quality.adapters.crosshair import (
    RUNTIME_ONLY,
    TARGETS,
    Target,
    check_seed,
    check_target,
    checked_targets,
    list_targets,
    require_expected,
)

if TYPE_CHECKING:
    import pytest

_ROOT = Path(__file__).resolve().parents[2]
_SEEDED = """
import icontract


@icontract.ensure(lambda result: result < 10)
def quebrada(n: int) -> int:
    return n % 11


@icontract.ensure(lambda result: result < 11)
def correta(n: int) -> int:
    return n % 11
"""


def test_crosshair_encontra_contrato_violado_semeado(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "semeado_xh.py").write_text(_SEEDED, encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    quebrada = check_target(Target("semeado_xh", "quebrada", "semeado_xh.py"), budget=5)
    correta = check_target(Target("semeado_xh", "correta", "semeado_xh.py"), budget=1)

    assert quebrada == ["semeado_xh.py::crosshair::quebrada"]
    assert correta == []


def test_canario_semeado_do_gate_e_encontrado() -> None:
    check_seed(budget=5)


def test_todo_alvo_listado_tem_contrato_analisavel_pelo_crosshair() -> None:
    found = checked_targets(list_targets(), _ROOT)

    require_expected(found)
    assert set(found) == TARGETS | RUNTIME_ONLY


def test_perfil_crosshair_do_hypothesis_usa_o_backend_crosshair() -> None:
    profile = settings.get_profile("crosshair")

    assert profile.backend == "crosshair"
    assert profile.deadline is None
