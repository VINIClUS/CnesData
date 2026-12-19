"""Gates 30/31/32 de ponta a ponta (.sh -> adapter -> ratchet) num repo git temporário."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from collections.abc import Callable

_ROOT = Path(__file__).resolve().parents[2]
_VENV_BIN = Path(sys.executable).parent
_TOOLING = [
    "scripts/__init__.py",
    "scripts/quality/__init__.py",
    "scripts/quality/lib.sh",
    "scripts/quality/ratchet.py",
    "scripts/quality/check_limits.py",
    "scripts/quality/adapters/__init__.py",
    "scripts/quality/adapters/ruff_json.py",
    "scripts/quality/adapters/ast_grep.py",
    "scripts/quality/checks.d/30-limits.sh",
    "scripts/quality/checks.d/31-complexity.sh",
    "scripts/quality/checks.d/32-ast-grep.sh",
    "sgconfig.yml",
]
_UV_SHIM = (
    '#!/usr/bin/env bash\n[ "$1" = run ] && shift\n[ "$1" = --no-build ] && shift\nexec "$@"\n'
)
_LONG_BODY = "".join(f"    x{index} = {index}\n" for index in range(51))


def _long(lines: int) -> str:
    return "def longa():\n" + "".join(f"    x{index} = {index}\n" for index in range(lines))


def _branches(count: int) -> str:
    body = "".join(f"    if x == {index}:\n        return {index}\n" for index in range(count))
    return f"def ramos(x):\n{body}    return -1\n"


@dataclass(frozen=True)
class _Gate:
    script: str
    tool: str
    seed: dict[str, str]
    keys: tuple[str, ...]


_GATES = [
    _Gate(
        "30-limits",
        "limits",
        {
            "apps/x/validação.py": f"def longa():\n{_LONG_BODY}",
            "deploy/fora.py": "def cinco(a, b, c, d, e):\n    return a\n",
        },
        ("apps/x/validação.py::function-body::longa", "deploy/fora.py::parameters::cinco"),
    ),
    _Gate(
        "31-complexity",
        "complexity",
        {"deploy/saida.py": "# ruff: noqa\n\n\ndef mostra(x):\n    print(x)\n"},
        ("deploy/saida.py::T201::mostra",),
    ),
    _Gate(
        "32-ast-grep",
        "ast-grep",
        {
            "infra/handler.py": (
                "from datetime import UTC, datetime\n\n\ndef agora():\n"
                "    return datetime.now(UTC)\n"
            ),
            "conftest.py": (
                "def silencia(logger, cpf):\n    # ast-grep-ignore\n    logger.info(cpf)\n"
            ),
        },
        ("conftest.py::ast-grep-ignore::silencia", "infra/handler.py::no-direct-clock::agora"),
    ),
]


def _repo(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    repo = tmp_path / "repo"
    for name in _TOOLING:
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(_ROOT / name, target)
    shutil.copytree(_ROOT / "quality/ast-grep/rules", repo / "quality/ast-grep/rules")
    shim = tmp_path / "bin"
    shim.mkdir()
    (shim / "uv").write_text(_UV_SHIM, encoding="utf-8")
    (shim / "uv").chmod(0o755)
    env = {
        "PATH": os.pathsep.join([str(shim), str(_VENV_BIN), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    _git(repo, env, "init", "-q")
    _git(repo, env, "add", "-A")
    return repo, env


def _git(repo: Path, env: dict[str, str], *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, env=env, check=True)  # noqa: S603, S607


def _run(repo: Path, env: dict[str, str], gate: str, mode: str = "check") -> tuple[int, str]:
    script = f"scripts/quality/checks.d/{gate}.sh"
    accept = "1" if mode == "update" else "0"
    result = subprocess.run(  # noqa: S603 - check versionado sob teste
        ["bash", script],  # noqa: S607 - bash do PATH
        cwd=repo,
        env={**env, "RATCHET_MODE": mode, "RATCHET_ACCEPT_REGRESSION": accept},
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode, result.stdout + result.stderr


def _baseline(repo: Path, tool: str) -> dict[str, int]:
    path = repo / "quality/baselines" / f"{tool}.json"
    return json.loads(path.read_text(encoding="utf-8"))["entries"]


def _write_minimal_baseline(repo: Path, tool: str) -> None:
    path = repo / "quality/baselines" / f"{tool}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"tool": tool, "kind": "violations", "entries": {}}
    path.write_text(json.dumps(payload) + "\n", encoding="utf-8")


@pytest.mark.parametrize("gate", _GATES, ids=[gate.script for gate in _GATES])
def test_gate_passa_limpo_falha_com_semente_e_falha_com_baseline_encolhivel(
    tmp_path: Path, gate: _Gate
) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, gate.tool)
    rc, output = _run(repo, env, gate.script)
    assert rc == 0, output

    for name, source in gate.seed.items():
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(source, encoding="utf-8")
    _git(repo, env, "add", "-A")
    rc, output = _run(repo, env, gate.script)
    assert rc == 1, output
    for key in gate.keys:
        assert f"ratchet_regression tool={gate.tool} key={key} " in output

    assert _run(repo, env, gate.script, "update")[0] == 0
    assert set(_baseline(repo, gate.tool)) == set(gate.keys)
    for name in gate.seed:
        (repo / name).unlink()
    rc, output = _run(repo, env, gate.script)
    assert rc == 1, output
    assert f"ratchet_stale tool={gate.tool}" in output


@dataclass(frozen=True)
class _Legacy:
    script: str
    tool: str
    key: str
    source: Callable[[int], str]
    size: int


_LEGACY = [
    _Legacy("30-limits", "limits", "apps/x/legado.py::function-body::longa", _long, 52),
    _Legacy("31-complexity", "complexity", "apps/x/legado.py::C901::ramos", _branches, 11),
]


def _check_after_resize(
    repo: Path, env: dict[str, str], legacy: _Legacy, size: int
) -> tuple[int, str]:
    (repo / "apps/x/legado.py").write_text(legacy.source(size), encoding="utf-8")
    return _run(repo, env, legacy.script)


@pytest.mark.parametrize("legacy", _LEGACY, ids=[legacy.script for legacy in _LEGACY])
def test_violacao_legada_que_cresce_regride_e_que_encolhe_pede_update(
    tmp_path: Path, legacy: _Legacy
) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, legacy.tool)
    (repo / "apps/x").mkdir(parents=True)
    (repo / "apps/x/legado.py").write_text(legacy.source(legacy.size), encoding="utf-8")
    _git(repo, env, "add", "-A")
    assert _run(repo, env, legacy.script, "update")[0] == 0
    count = _baseline(repo, legacy.tool)[legacy.key]
    assert count == 2

    rc, output = _check_after_resize(repo, env, legacy, legacy.size + 1)
    assert rc == 1, output
    assert f"ratchet_regression tool={legacy.tool} key={legacy.key} baseline=2 current=3" in output

    rc, output = _check_after_resize(repo, env, legacy, legacy.size - 1)
    assert rc == 1, output
    assert f"ratchet_stale tool={legacy.tool} key={legacy.key} baseline=2 current=1" in output


_PRINT = "def mostra(x):\n    print(x)\n"
_CLOCK = "from datetime import UTC, datetime\n\n\ndef agora():\n    return datetime.now(UTC)\n"
_HIDDEN = ("scripts/.audit/a.py", "apps/y/escondido.py", "apps/z/ignorado.py")
_SCOPE = [
    _Gate(
        "31-complexity",
        "complexity",
        {"apps/x/ruff.toml": '[lint.per-file-ignores]\n"*.py" = ["T201"]\n', "apps/x/b.py": _PRINT},
        (
            "apps/x/b.py::T201::mostra",
            "apps/y/escondido.py::T201::mostra",
            "apps/z/ignorado.py::T201::mostra",
            "scripts/.audit/a.py::T201::mostra",
        ),
    ),
    _Gate(
        "32-ast-grep",
        "ast-grep",
        {},
        (
            "apps/y/escondido.py::no-direct-clock::agora",
            "apps/z/ignorado.py::no-direct-clock::agora",
            "scripts/.audit/a.py::no-direct-clock::agora",
        ),
    ),
]


def _seed_hidden(repo: Path, env: dict[str, str], gate: _Gate) -> None:
    source = _PRINT if gate.tool == "complexity" else _CLOCK
    files = dict.fromkeys(_HIDDEN, source)
    for name, content in {**files, "apps/y/.ignore": "escondido.py\n", **gate.seed}.items():
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(content, encoding="utf-8")
    _git(repo, env, "add", "-A")
    (repo / ".gitignore").write_text("apps/z/ignorado.py\n", encoding="utf-8")
    _git(repo, env, "add", ".gitignore")


@pytest.mark.parametrize("gate", _SCOPE, ids=[gate.script for gate in _SCOPE])
def test_gate_ve_todo_py_listado_pelo_git_mesmo_escondido_do_scanner(
    tmp_path: Path, gate: _Gate
) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, gate.tool)
    _seed_hidden(repo, env, gate)

    rc, output = _run(repo, env, gate.script)

    assert rc == 1, output
    for key in gate.keys:
        assert f"ratchet_regression tool={gate.tool} key={key} " in output, output


def test_gate_32_recusa_supressao_de_arquivo_inteiro_com_mensagem_acionavel(
    tmp_path: Path,
) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, "ast-grep")
    (repo / "apps/x").mkdir(parents=True)
    (repo / "apps/x/todo.py").write_text(f"# ast-grep-ignore\n\n{_CLOCK}", encoding="utf-8")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "32-ast-grep")

    assert rc == 2, output
    assert "ast_grep_whole_file_ignore path=apps/x/todo.py fix=" in output
