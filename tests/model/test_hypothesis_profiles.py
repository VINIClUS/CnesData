"""Perfis Hypothesis: seleção por HYPOTHESIS_PROFILE no conftest raiz e herança do race."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_PROBE = Path(__file__).with_name("probe_hypothesis_profile.py")
_RACE_TESTS = _ROOT / "tests" / "property" / "test_tenant_context_race.py"


def _perfil_ativo(tmp_path: Path, env: dict[str, str], extra: tuple[Path, ...]) -> object:
    report = tmp_path / "perfil.json"
    base = {key: value for key, value in os.environ.items() if key != "HYPOTHESIS_PROFILE"}
    command = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"]
    result = subprocess.run(  # noqa: S603 - trusted interpreter running the repo probe
        [*command, "-k", "relata_perfil_ativo", str(_PROBE), *map(str, extra)],
        cwd=_ROOT,
        env={**base, **env, "PROBE_REPORT": str(report)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(report.read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    ("env", "extra", "esperado"),
    [
        pytest.param(
            {"HYPOTHESIS_PROFILE": "nightly"},
            (),
            {"nome": "nightly", "max_examples": 1000, "derandomize": False, "deadline": None},
            id="nightly-mil-exemplos",
        ),
        pytest.param(
            {"CI": "true"},
            (),
            {"nome": "ci", "max_examples": 100, "derandomize": True, "deadline": None},
            id="ci-detectado-sem-variavel",
        ),
        pytest.param(
            {"HYPOTHESIS_PROFILE": "dev"},
            (_RACE_TESTS,),
            {"nome": "race", "max_examples": 50, "derandomize": False, "deadline": None},
            id="race-herda-dev",
        ),
        pytest.param(
            {"HYPOTHESIS_PROFILE": "ci"},
            (_RACE_TESTS,),
            {"nome": "race", "max_examples": 50, "derandomize": True, "deadline": None},
            id="race-herda-ci",
        ),
    ],
)
def test_perfil_ativo_segue_o_ambiente(
    tmp_path: Path, env: dict[str, str], extra: tuple[Path, ...], esperado: dict[str, object]
) -> None:
    assert _perfil_ativo(tmp_path, env, extra) == esperado
