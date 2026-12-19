"""Gates de código morto de ponta a ponta (.sh -> adapter -> ratchet) num repo git temporário."""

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
    "scripts/quality/adapters/vulture.py",
    "scripts/quality/adapters/framework_facts.py",
    "scripts/quality/adapters/knip.py",
    "scripts/quality/adapters/go_deadcode.py",
    "scripts/quality/checks.d/40-dead-code.sh",
    "scripts/quality/nightly.d/40-dead-code-web.sh",
    "scripts/quality/nightly.d/41-dead-code-go.sh",
    "quality/vulture_whitelist.py",
]
_UV_SHIM = (
    '#!/usr/bin/env bash\n[ "$1" = run ] && shift\n[ "$1" = --no-build ] && shift\nexec "$@"\n'
)
_BUN_SHIM = (
    "#!/usr/bin/env bash\n"
    "runtime=node\n"
    '[ "$1" = --bun ] && runtime=bun && shift\n'
    '[ "$1" = run ] && shift\n'
    '[ "$1" = --silent ] && shift\n'
    '[ "$1" = codegen ] && exit 0\n'
    '[ "$runtime" = bun ] || { echo knip_fora_do_runtime_do_bun >&2; exit 3; }\n'
    'cat "$FAKE_TOOL_DIR/knip.json"\n'
    'exit "$(cat "$FAKE_TOOL_DIR/knip.rc")"\n'
)
_GO_SHIM = (
    "#!/usr/bin/env bash\n"
    'if [ "$1" = build ]; then\n'
    '  case " $* " in *" -modfile=tools.go.mod "*) ;; *) echo sem_modfile >&2; exit 3 ;; esac\n'
    '  while [ "$#" -gt 0 ]; do [ "$1" = -o ] && out="$2"; shift; done\n'
    '  printf \'#!/usr/bin/env bash\\ncat "$FAKE_TOOL_DIR/$GOOS.json"\\n\' >"$out"\n'
    '  chmod +x "$out"\n'
    "  exit 0\n"
    "fi\n"
    'cat "$FAKE_TOOL_DIR/$GOOS.files"\n'
)
_WEB = "apps/web_dashboard"
_GO = "apps/dump_agent_go"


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
    for name, content in {"uv": _UV_SHIM, "bun": _BUN_SHIM, "go": _GO_SHIM}.items():
        _write(shim / name, content, 0o755)
    _write(repo / _WEB / "node_modules/.bin/knip", "#!/usr/bin/env bash\n", 0o755)
    fake = tmp_path / "fake"
    fake.mkdir()
    env = {
        "PATH": os.pathsep.join([str(shim), str(_VENV_BIN), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
        "FAKE_TOOL_DIR": str(fake),
    }
    _git(repo, env, "init", "-q")
    _git(repo, env, "add", "-A")
    return repo, env


def _run(repo: Path, env: dict[str, str], script: str, mode: str = "check") -> tuple[int, str]:
    accept = "1" if mode == "update" else "0"
    result = subprocess.run(  # noqa: S603 - check versionado sob teste
        ["bash", f"scripts/quality/{script}.sh"],  # noqa: S607 - bash do PATH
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
    payload = {"tool": tool, "kind": "violations", "entries": {}}
    _write(repo / "quality/baselines" / f"{tool}.json", json.dumps(payload) + "\n")


def _python_state(repo: Path, env: dict[str, str], dirty: bool) -> None:
    _write(repo / "packages/x/src/x/vivo.py", "def usada():\n    return 1\n\n\nusada()\n")
    seeded = repo / "packages/x/src/x/semente.py"
    if dirty:
        _write(seeded, "def orfa_semeada():\n    return 2\n")
    else:
        seeded.unlink(missing_ok=True)
    _git(repo, env, "add", "-A")


def _web_state(repo: Path, env: dict[str, str], dirty: bool) -> None:
    exports = [{"name": "SOBRA", "line": 5, "col": 14}] if dirty else []
    rows = [{"file": "src/a.ts", "exports": exports}] if dirty else []
    fake = Path(env["FAKE_TOOL_DIR"])
    _write(fake / "knip.json", json.dumps({"issues": rows, "suppressed": []}))
    _write(fake / "knip.rc", "1\n" if dirty else "0\n")


def _go_state(repo: Path, env: dict[str, str], dirty: bool) -> None:
    _write(repo / _GO / "comum.go", "package p\n")
    fake = Path(env["FAKE_TOOL_DIR"])
    funcs = [{"Name": "Morta", "Position": {"File": "comum.go", "Line": 3, "Col": 6}}]
    payload = [{"Name": "p", "Path": "m/p", "Funcs": funcs}] if dirty else []
    for goos in ("linux", "windows"):
        _write(fake / f"{goos}.json", json.dumps(payload))
        _write(fake / f"{goos}.files", f"{repo / _GO / 'comum.go'}\n")


@dataclass(frozen=True)
class _Gate:
    script: str
    tool: str
    state: Callable[[Path, dict[str, str], bool], None]
    key: str


_GATES = [
    _Gate(
        "checks.d/40-dead-code",
        "dead-code-py",
        _python_state,
        "packages/x/src/x/semente.py::unused-function::orfa_semeada",
    ),
    _Gate(
        "nightly.d/40-dead-code-web",
        "dead-code-web",
        _web_state,
        "apps/web_dashboard/src/a.ts::exports::SOBRA",
    ),
    _Gate(
        "nightly.d/41-dead-code-go",
        "dead-code-go",
        _go_state,
        "apps/dump_agent_go/comum.go::unreachable-func::Morta",
    ),
]


@pytest.mark.parametrize("gate", _GATES, ids=[gate.tool for gate in _GATES])
def test_gate_passa_limpo_falha_com_semente_e_falha_com_baseline_encolhivel(
    tmp_path: Path, gate: _Gate
) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, gate.tool)
    gate.state(repo, env, False)
    rc, output = _run(repo, env, gate.script)
    assert rc == 0, output

    gate.state(repo, env, True)
    rc, output = _run(repo, env, gate.script)
    assert rc == 1, output
    assert f"ratchet_regression tool={gate.tool} key={gate.key} baseline=0 current=1" in output

    assert _run(repo, env, gate.script, "update")[0] == 0
    assert _baseline(repo, gate.tool) == {gate.key: 1}
    gate.state(repo, env, False)
    rc, output = _run(repo, env, gate.script)
    assert rc == 1, output
    assert f"ratchet_stale tool={gate.tool} key={gate.key} baseline=1 current=0" in output


def test_gate_python_le_uso_de_deploy_e_scripts_mas_nao_de_testes(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, "dead-code-py")
    lidas = ("lida_no_deploy", "lida_em_script", "lida_so_em_teste")
    _write(repo / "packages/x/src/x/vivo.py", "".join(f"def {n}():\n    pass\n\n\n" for n in lidas))
    _write(repo / "deploy/publica.py", "from x.vivo import lida_no_deploy\n\nlida_no_deploy()\n")
    _write(
        repo / "scripts/ferramenta.py", "from x.vivo import lida_em_script\n\nlida_em_script()\n"
    )
    for teste in ("scripts/tests/test_vivo.py", "scripts/vivo_test.py", "deploy/d/conftest.py"):
        _write(repo / teste, "from x.vivo import lida_so_em_teste\n\nlida_so_em_teste()\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, "checks.d/40-dead-code")

    found = [line.split()[2] for line in output.splitlines() if "ratchet_regression" in line]
    assert (rc, found) == (1, ["key=packages/x/src/x/vivo.py::unused-function::lida_so_em_teste"])


def _bare_path(tmp_path: Path) -> str:
    bare = tmp_path / "sysbin"
    bare.mkdir()
    for tool in ("bash", "dirname"):
        found = shutil.which(tool)
        assert found is not None
        (bare / tool).symlink_to(found)
    return str(bare)


@pytest.mark.parametrize(
    ("script", "tool"),
    [("nightly.d/40-dead-code-web", "knip"), ("nightly.d/41-dead-code-go", "deadcode")],
)
def test_gate_noturno_sem_toolchain_falha_em_vez_de_pular(
    tmp_path: Path, script: str, tool: str
) -> None:
    repo, env = _repo(tmp_path)

    rc, output = _run(repo, {**env, "PATH": _bare_path(tmp_path)}, script)

    assert rc == 2, output
    assert f"dead_code_toolchain_missing tool={tool} " in output


def test_gate_web_sem_knip_instalado_pelo_lock_falha(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    (repo / _WEB / "node_modules/.bin/knip").unlink()

    rc, output = _run(repo, env, "nightly.d/40-dead-code-web")

    assert rc == 2, output
    assert "dead_code_toolchain_missing tool=knip " in output


def test_gate_web_propaga_erro_de_configuracao_do_knip(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _write_minimal_baseline(repo, "dead-code-web")
    fake = Path(env["FAKE_TOOL_DIR"])
    _write(fake / "knip.json", "ERROR: Invalid input\n")
    _write(fake / "knip.rc", "2\n")

    rc, output = _run(repo, env, "nightly.d/40-dead-code-web")

    assert rc == 2, output
    assert "ERROR: Invalid input" in output
