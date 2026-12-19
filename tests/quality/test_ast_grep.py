"""Regras ast-grep do repo: casos próprios, escopo por caminho e chaves de ratchet."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from scripts.quality.adapters.ast_grep import keys

_ROOT = Path(__file__).resolve().parents[2]
_AST_GREP = Path(sys.executable).parent / "ast-grep"
_RULE_DIR = _ROOT / "quality/ast-grep/rules"
_TEST_DIR = _ROOT / "quality/ast-grep/rule-tests"
_RULES = {"no-direct-clock", "logger-fstring", "logger-pii", "tenant-key-outside-helper"}


def _ast_grep(*args: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - ast-grep do próprio venv
        [str(_AST_GREP), *args], capture_output=True, text=True, check=False, cwd=cwd
    )


def _yaml(path: Path) -> dict[str, object]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_conjunto_de_regras_versionadas_e_o_esperado() -> None:
    assert {_yaml(path)["id"] for path in _RULE_DIR.glob("*.yml")} == _RULES


@pytest.mark.parametrize("rule", sorted(_RULES))
def test_cada_regra_tem_casos_validos_e_invalidos(rule: str) -> None:
    case = _yaml(_TEST_DIR / f"{rule}-test.yml")

    assert case["id"] == rule
    assert case["valid"]
    assert case["invalid"]


def test_regras_passam_nos_proprios_casos() -> None:
    result = _ast_grep("test", cwd=_ROOT)

    assert result.returncode == 0, result.stdout + result.stderr


def _scan(tmp_path: Path, files: dict[str, str]) -> list[str]:
    for name, source in files.items():
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
    config = str(_ROOT / "sgconfig.yml")
    result = _ast_grep("scan", "-c", config, "--json=stream", *files, cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    return keys(result.stdout, tmp_path)


_CLOCK = "from datetime import UTC, datetime\n\n\ndef agora():\n    return datetime.now(UTC)\n"
_TENANT = 'def particao(tenant):\n    return f"TENANT#{tenant}"\n'
_LOG = 'def registra(logger, cpf):\n    logger.info(f"cpf={cpf}")\n'


def test_relogio_e_chave_de_tenant_valem_fora_de_testes_e_do_helper(tmp_path: Path) -> None:
    files = {
        "apps/x/src/a.py": _CLOCK,
        "apps/x/tests/test_a.py": _CLOCK,
        "tests/test_b.py": _CLOCK + _TENANT,
        "apps/x/src/chaves.py": _TENANT,
        "packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_keys.py": _TENANT,
    }

    assert _scan(tmp_path, files) == [
        "apps/x/src/a.py::no-direct-clock::agora",
        "apps/x/src/chaves.py::tenant-key-outside-helper::particao",
    ]


def test_regras_de_logger_valem_tambem_em_testes(tmp_path: Path) -> None:
    files = {"apps/x/src/a.py": _LOG, "tests/test_a.py": _LOG}

    assert _scan(tmp_path, files) == [
        "apps/x/src/a.py::logger-fstring::registra",
        "apps/x/src/a.py::logger-pii::registra",
        "tests/test_a.py::logger-fstring::registra",
        "tests/test_a.py::logger-pii::registra",
    ]


def test_adapter_usa_funcao_envolvente_e_ignora_linhas_vazias(tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text("x = 1\n\n\nclass C:\n    def m(self):\n        pass\n")
    records = [
        {"file": "a.py", "ruleId": "logger-pii", "range": {"start": {"line": 5}}},
        {"file": "a.py", "ruleId": "no-direct-clock", "range": {"start": {"line": 0}}},
    ]
    stream = "\n".join(json.dumps(record) for record in records) + "\n\n"

    assert keys(stream, tmp_path) == [
        "a.py::logger-pii::C.m",
        "a.py::no-direct-clock::<module>",
    ]
