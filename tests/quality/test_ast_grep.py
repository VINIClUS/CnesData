"""Regras ast-grep do repo: casos próprios, escopo por caminho e chaves de ratchet."""

from __future__ import annotations

import io
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from scripts.quality.adapters.ast_grep import hidden_keys, keys, main, whole_file_ignore

_ROOT = Path(__file__).resolve().parents[2]
_AST_GREP = Path(sys.executable).parent / "ast-grep"
_RULE_DIR = _ROOT / "quality/ast-grep/rules"
_TEST_DIR = _ROOT / "quality/ast-grep/rule-tests"
_RULES = {
    "no-direct-clock",
    "logger-fstring",
    "logger-pii",
    "tenant-key-outside-helper",
    "tenant-id-outside-constructor",
}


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


_SMART = "def parse_tenant_id(raw):\n    return TenantId(raw)\n"
_DIRETO = "def fronteira(raw):\n    return TenantId(raw)\n"


def test_tenant_id_so_nasce_em_types_py_fora_de_testes(tmp_path: Path) -> None:
    files = {
        "packages/cnes_domain/src/cnes_domain/types.py": _SMART + _DIRETO,
        "apps/x/src/a.py": _DIRETO,
        "apps/x/src/b.py": _SMART,
        "scripts/c.py": _DIRETO,
        "apps/x/tests/test_a.py": _DIRETO,
        "apps/x/tests/conftest.py": _DIRETO,
        "tests/test_b.py": _DIRETO,
    }

    assert _scan(tmp_path, files) == [
        "apps/x/src/a.py::tenant-id-outside-constructor::fronteira",
        "apps/x/src/b.py::tenant-id-outside-constructor::parse_tenant_id",
        "scripts/c.py::tenant-id-outside-constructor::fronteira",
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


_SUPPRESSED = """\
from datetime import UTC, datetime

TEXTO = "ast-grep-ignore dentro de string nao conta"


def agora():
    # ast-grep-ignore
    return datetime.now(UTC), datetime.utcnow()


def depois():
    return datetime.now(UTC)  # ast-grep-ignore: no-direct-clock


def nada():
    # ast-grep-ignore
    return 1
"""
_HIDDEN_KEYS = [
    "apps/x/src/a.py::ast-grep-ignore::agora",
    "apps/x/src/a.py::ast-grep-ignore::agora",
    "apps/x/src/a.py::ast-grep-ignore::depois",
]


def _write(root: Path, files: dict[str, str]) -> list[str]:
    for name, source in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(source, encoding="utf-8")
    return list(files)


def test_supressao_inline_vira_uma_chave_por_match_escondido(tmp_path: Path) -> None:
    paths = _write(tmp_path, {"apps/x/src/a.py": _SUPPRESSED})

    assert hidden_keys(paths, tmp_path, _ROOT / "sgconfig.yml") == _HIDDEN_KEYS


def test_supressao_sem_match_escondido_ou_em_caminho_ignorado_nao_gera_chave(
    tmp_path: Path,
) -> None:
    files = {
        "apps/x/src/limpo.py": 'x = "ast-grep-ignore"\n',
        "apps/x/tests/test_a.py": _SUPPRESSED,
    }

    assert hidden_keys(_write(tmp_path, files), tmp_path, _ROOT / "sgconfig.yml") == []


def test_supressao_de_arquivo_inteiro_tambem_conta_cada_match_escondido(tmp_path: Path) -> None:
    source = "# ast-grep-ignore\n\n" + _CLOCK + _CLOCK.replace("agora", "depois")
    paths = _write(tmp_path, {"apps/x/src/a.py": source})

    assert hidden_keys(paths, tmp_path, _ROOT / "sgconfig.yml") == [
        "apps/x/src/a.py::ast-grep-ignore::agora",
        "apps/x/src/a.py::ast-grep-ignore::depois",
    ]


@pytest.mark.parametrize(
    ("source", "whole_file"),
    [
        ("# ast-grep-ignore\n\nx = 1\n", True),
        ("# ast-grep-ignore: no-direct-clock\n   \nx = 1\n", True),
        ("#!/usr/bin/env python\n# ast-grep-ignore\n\nx = 1\n", False),
        ('"""Doc."""\n# ast-grep-ignore\n\nx = 1\n', False),
        ("# ast-grep-ignore\nx = 1\n", False),
        ("x = 1  # ast-grep-ignore\n\ny = 2\n", False),
    ],
)
def test_detecta_a_forma_de_arquivo_inteiro_como_o_ast_grep(source: str, whole_file: bool) -> None:
    assert whole_file_ignore(source) is whole_file


def test_comentario_que_nao_esconde_nada_vira_unused_suppression(tmp_path: Path) -> None:
    assert _scan(tmp_path, {"apps/x/src/a.py": "# ast-grep-ignore\nx = 1\n"}) == [
        "apps/x/src/a.py::unused-suppression::<module>"
    ]


def _repo_config(root: Path) -> None:
    shutil.copy2(_ROOT / "sgconfig.yml", root / "sgconfig.yml")
    shutil.copytree(_RULE_DIR, root / "quality/ast-grep/rules")


def test_cli_de_supressoes_le_caminhos_separados_por_nul(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    _repo_config(tmp_path)
    _write(tmp_path, {"apps/x/src/validação.py": _SUPPRESSED, "limpo.py": "x = 1\n"})
    listed = "apps/x/src/validação.py\0limpo.py\0removido.py\0"
    monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(listed.encode())))

    assert main(["--suppressions"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        key.replace("a.py", "validação.py") for key in _HIDDEN_KEYS
    ]


def test_cli_recusa_supressao_de_arquivo_inteiro_com_mensagem_acionavel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.chdir(tmp_path)
    _repo_config(tmp_path)
    _write(tmp_path, {"apps/x/src/a.py": "# ast-grep-ignore\n\n" + _CLOCK})
    monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(b"apps/x/src/a.py\0")))

    assert main(["--suppressions"]) == 2
    assert "ast_grep_whole_file_ignore path=apps/x/src/a.py fix=" in caplog.text


def test_cli_padrao_converte_o_stream_do_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "a.py").write_text("def f():\n    pass\n", encoding="utf-8")
    record = {"file": "./a.py", "ruleId": "logger-pii", "range": {"start": {"line": 1}}}
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(record) + "\n"))

    assert main([]) == 0
    assert capsys.readouterr().out == "a.py::logger-pii::f\n"
