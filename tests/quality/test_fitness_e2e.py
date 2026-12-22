"""Gates de fitness de ponta a ponta (.sh -> fitness -> ratchet) num repo git temporário."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_VENV_BIN = Path(sys.executable).parent
_FITNESS = sorted(p.name for p in (_ROOT / "scripts/quality/fitness").glob("*.py"))
_TOOLING = [
    "scripts/__init__.py",
    "scripts/quality/__init__.py",
    "scripts/quality/lib.sh",
    "scripts/quality/ratchet.py",
    "scripts/quality/symbols.py",
    "scripts/quality/adapters/__init__.py",
    "scripts/quality/adapters/framework_facts.py",
    "scripts/quality/checks.d/33-fitness-cycles.sh",
    *(f"scripts/quality/fitness/{name}" for name in _FITNESS),
]
_UV_SHIM = (
    '#!/usr/bin/env bash\n[ "$1" = run ] && shift\n[ "$1" = --no-build ] && shift\nexec "$@"\n'
)
_PKG = "packages/fit/src/qltfit"


def _write(path: Path, content: str, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    path.chmod(mode)


def _git(repo: Path, env: dict[str, str], *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, env=env, check=True)  # noqa: S603, S607


def _repo(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    repo = tmp_path / "repo"
    for name in _TOOLING:
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(_ROOT / name, target)
    shim = tmp_path / "bin"
    _write(shim / "uv", _UV_SHIM, 0o755)
    env = {
        "PATH": os.pathsep.join([str(shim), str(_VENV_BIN), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    for package in ("", "/a", "/b", "/core", "/uso"):
        _write(repo / f"{_PKG}{package}/__init__.py", "")
    _git(repo, env, "init", "-q")
    _git(repo, env, "add", "-A")
    return repo, env


def _run(repo: Path, env: dict[str, str], script: str, mode: str = "check") -> tuple[int, str]:
    accept = env.get("RATCHET_ACCEPT_REGRESSION", "1" if mode == "update" else "0")
    result = subprocess.run(  # noqa: S603 - check versionado sob teste
        ["bash", f"scripts/quality/{script}.sh"],  # noqa: S607 - bash do PATH
        cwd=repo,
        env={**env, "RATCHET_MODE": mode, "RATCHET_ACCEPT_REGRESSION": accept},
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode, result.stdout + result.stderr


def _baseline(repo: Path, tool: str, kind: str, entries: dict[str, float]) -> None:
    payload = {"tool": tool, "kind": kind, "entries": entries}
    _write(repo / "quality/baselines" / f"{tool}.json", json.dumps(payload) + "\n")


def _entries(repo: Path, tool: str) -> dict[str, float]:
    path = repo / "quality/baselines" / f"{tool}.json"
    return json.loads(path.read_text(encoding="utf-8"))["entries"]


def _cycle_state(repo: Path, env: dict[str, str], dirty: bool) -> None:
    _write(repo / f"{_PKG}/a/x.py", "from qltfit.b.y import Y\n\n\ndef usa():\n    return Y\n")
    back = "from qltfit.a.x import X\n\n" if dirty else ""
    _write(repo / f"{_PKG}/b/y.py", f"{back}Y = 1\n")
    _git(repo, env, "add", "-A")


def test_gate_de_ciclos_passa_limpo_falha_com_ciclo_e_falha_com_baseline_encolhivel(
    tmp_path: Path,
) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    script = "checks.d/33-fitness-cycles"
    _cycle_state(repo, env, dirty=False)
    rc, output = _run(repo, env, script)
    assert rc == 0, output

    _cycle_state(repo, env, dirty=True)
    rc, output = _run(repo, env, script)
    assert rc == 1, output
    key = f"{_PKG}/b::component-cycle::qltfit.a"
    assert f"ratchet_regression tool=fitness-cycles key={key} baseline=0 current=1" in output

    assert _run(repo, env, script, "update")[0] == 0
    forward = f"{_PKG}/a::component-cycle::qltfit.b"
    assert _entries(repo, "fitness-cycles") == {key: 1, forward: 1}
    _cycle_state(repo, env, dirty=False)
    rc, output = _run(repo, env, script)
    assert rc == 1, output
    assert f"ratchet_stale tool=fitness-cycles key={key} baseline=1 current=0" in output


def test_import_a_mais_em_aresta_que_ja_fecha_ciclo_nao_regride(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    script = "checks.d/33-fitness-cycles"
    _cycle_state(repo, env, dirty=True)
    assert _run(repo, env, script, "update")[0] == 0
    _write(
        repo / f"{_PKG}/b/z.py", "from qltfit.a.x import usa\n\n\ndef outra():\n    return usa()\n"
    )
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, script)

    assert rc == 0, output
    assert _entries(repo, "fitness-cycles") == {
        f"{_PKG}/a::component-cycle::qltfit.b": 1,
        f"{_PKG}/b::component-cycle::qltfit.a": 1,
    }


def test_gate_falha_alto_com_diretorio_de_src_sem_init(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _cycle_state(repo, env, dirty=False)
    _write(repo / f"{_PKG}/solto/fora.py", "from qltfit.a.x import usa\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "checks.d/33-fitness-cycles")

    assert rc == 2, output
    assert f"fitness_namespace_package dir={_PKG}/solto " in output


def test_gate_so_le_o_src_de_primeiro_nivel_do_pacote(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _cycle_state(repo, env, dirty=False)
    _write(repo / "packages/fit/tests/src/solto/fora.py", "from qltfit.a.x import usa\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "checks.d/33-fitness-cycles")

    assert rc == 0, output


_NAMESPACES = "quality/fitness-namespaces.txt"


def _namespace_state(
    repo: Path, env: dict[str, str], entry: str = " exigido por tests/p.py"
) -> None:
    _write(repo / _NAMESPACES, f"# cabeçalho\n{_PKG}/solto{entry}\n")
    _write(repo / f"{_PKG}/solto/fora.py", "from qltfit.a.x import usa\n")
    _git(repo, env, "add", "-A")


def test_namespace_declarado_entra_no_grafo_e_ciclo_por_ele_falha(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _cycle_state(repo, env, dirty=False)
    _namespace_state(repo, env)
    assert _run(repo, env, "checks.d/33-fitness-cycles")[0] == 0
    _write(repo / f"{_PKG}/a/w.py", "from qltfit.solto.fora import usa\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "checks.d/33-fitness-cycles")

    assert rc == 1, output
    for key in (
        f"{_PKG}/solto::component-cycle::qltfit.a",
        f"{_PKG}/a::component-cycle::qltfit.solto",
    ):
        assert f"ratchet_regression tool=fitness-cycles key={key} baseline=0 current=1" in output


@pytest.mark.parametrize("change", ["ganha-init", "some"])
def test_namespace_declarado_obsoleto_falha_alto(tmp_path: Path, change: str) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _cycle_state(repo, env, dirty=False)
    _namespace_state(repo, env)
    if change == "ganha-init":
        _write(repo / f"{_PKG}/solto/__init__.py", "")
    else:
        shutil.rmtree(repo / f"{_PKG}/solto")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "checks.d/33-fitness-cycles")

    assert rc == 2, output
    assert f"fitness_namespace_stale dir={_PKG}/solto " in output


def test_namespace_declarado_sem_motivo_falha_alto(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _cycle_state(repo, env, dirty=False)
    _namespace_state(repo, env, entry="")

    rc, output = _run(repo, env, "checks.d/33-fitness-cycles")

    assert rc == 2, output
    assert "fitness_namespace_entry line=2 " in output


def test_import_so_de_type_checking_nao_fecha_ciclo_no_gate(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _cycle_state(repo, env, dirty=False)
    back = "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    from qltfit.a.x import X\n"
    _write(repo / f"{_PKG}/b/y.py", f"{back}\nY = 1\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "checks.d/33-fitness-cycles")

    assert rc == 0, output


_COMMIT = ("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm")
