"""Hook PostToolUse do Claude Code: formata só o .py editado e nunca bloqueia."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_RUFF = Path(sys.executable).parent / "ruff"
_DIRTY = "import os\nfrom sys import path\nx  =  [ path ]\n"
_CLEAN = "import os\nfrom sys import path\n\nx = [path]\n"


def _repo(tmp_path: Path, *, com_ruff: bool = True) -> Path:
    repo = tmp_path / "meu repo"
    (repo / "scripts/quality").mkdir(parents=True)
    shutil.copy(_ROOT / "scripts/quality/format_hook.sh", repo / "scripts/quality")
    (repo / "ruff.toml").write_text(
        'extend-exclude = ["vendor"]\n[lint]\nselect = ["F", "I"]\n', encoding="utf-8"
    )
    if com_ruff:
        (repo / ".venv/bin").mkdir(parents=True)
        (repo / ".venv/bin/ruff").symlink_to(_RUFF)
    return repo


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def _hook(repo: Path, payload: str) -> subprocess.CompletedProcess[str]:
    settings = json.loads((_ROOT / ".claude/settings.json").read_text(encoding="utf-8"))
    (entry,) = settings["hooks"]["PostToolUse"]
    return subprocess.run(  # noqa: S603 - comando versionado do hook sob teste
        ["bash", "-c", entry["hooks"][0]["command"]],  # noqa: S607 - bash do PATH
        input=payload,
        capture_output=True,
        text=True,
        check=False,
        cwd=repo.parent,
        env={**os.environ, "CLAUDE_PROJECT_DIR": str(repo)},
        timeout=30,
    )


def _edit(repo: Path, file: Path) -> subprocess.CompletedProcess[str]:
    return _hook(repo, json.dumps({"tool_input": {"file_path": str(file)}}))


def _silencioso(result: subprocess.CompletedProcess[str]) -> bool:
    return (result.returncode, result.stdout, result.stderr) == (0, "", "")


def test_formata_o_py_editado_sem_remover_import_ainda_nao_usado(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    file = _write(repo / "pasta com espaco/novo modulo.py", _DIRTY)

    result = _edit(repo, file)

    assert _silencioso(result)
    assert file.read_text(encoding="utf-8") == _CLEAN


@pytest.mark.parametrize("nome", ["nota.md", "vendor/lib.py", "../repo-irmao/fora.py"])
def test_nao_toca_arquivo_fora_do_escopo(tmp_path: Path, nome: str) -> None:
    repo = _repo(tmp_path)
    file = _write(repo / nome, _DIRTY)

    result = _edit(repo, file)

    assert _silencioso(result)
    assert file.read_text(encoding="utf-8") == _DIRTY


@pytest.mark.parametrize("payload", ["", "nao e json", "{}", '{"tool_input": {}}'])
def test_entrada_invalida_nao_bloqueia(tmp_path: Path, payload: str) -> None:
    assert _silencioso(_hook(_repo(tmp_path), payload))


def test_erro_de_sintaxe_nao_bloqueia(tmp_path: Path) -> None:
    repo = _repo(tmp_path)

    assert _silencioso(_edit(repo, _write(repo / "quebrado.py", "def (:\n")))


def test_sem_ruff_no_repo_nao_faz_nada(tmp_path: Path) -> None:
    repo = _repo(tmp_path, com_ruff=False)
    file = _write(repo / "a.py", _DIRTY)

    assert _silencioso(_edit(repo, file))
    assert file.read_text(encoding="utf-8") == _DIRTY


def test_sem_o_script_o_hook_continua_sem_bloquear(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    (repo / "scripts/quality/format_hook.sh").unlink()

    assert _silencioso(_edit(repo, _write(repo / "a.py", _DIRTY)))
