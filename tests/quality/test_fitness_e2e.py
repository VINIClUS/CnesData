"""Gates de fitness de ponta a ponta (.sh -> fitness -> ratchet) num repo git temporário."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from scripts.quality.fitness.__main__ import DEFAULT_TOLERANCE

_ROOT = Path(__file__).resolve().parents[2]
_VENV_BIN = Path(sys.executable).parent
_FITNESS = sorted(p.name for p in (_ROOT / "scripts/quality/fitness").glob("*.py"))
_TOOLING = [
    "scripts/__init__.py",
    "scripts/quality/__init__.py",
    "scripts/quality/lib.sh",
    "scripts/quality/ratchet.py",
    "scripts/quality/check_limits.py",
    "scripts/quality/adapters/__init__.py",
    "scripts/quality/adapters/framework_facts.py",
    "scripts/quality/checks.d/33-fitness-cycles.sh",
    "scripts/quality/checks.d/34-fitness-main-sequence.sh",
    "scripts/quality/nightly.d/60-fitness-report.sh",
    *(f"scripts/quality/fitness/{name}" for name in _FITNESS),
    "scripts/quality/fitness/go/go.mod",
    "scripts/quality/fitness/go/main.go",
]
_UV_SHIM = (
    '#!/usr/bin/env bash\n[ "$1" = run ] && shift\n[ "$1" = --no-build ] && shift\nexec "$@"\n'
)
_GO_SHIM = (
    "#!/usr/bin/env bash\n"
    'if [ "$1" = test ]; then\n'
    '  echo "go_test_extrator dir=$(basename "$PWD")"\n'
    '  exit "$(cat "$FAKE_TOOL_DIR/go-test.rc" 2>/dev/null || echo 0)"\n'
    "fi\n"
    'if [ "$1" = build ]; then\n'
    '  while [ "$#" -gt 0 ]; do [ "$1" = -o ] && out="$2"; shift; done\n'
    '  printf \'#!/usr/bin/env bash\\ncat "$FAKE_TOOL_DIR/facts.json"\\n\' >"$out"\n'
    '  chmod +x "$out"\n'
    "  exit 0\n"
    "fi\n"
    'cat "$FAKE_TOOL_DIR/$GOOS.list.json"\n'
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
    _write(shim / "go", _GO_SHIM, 0o755)
    env = {
        "PATH": os.pathsep.join([str(shim), str(_VENV_BIN), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
        "FAKE_TOOL_DIR": str(tmp_path / "fake"),
    }
    for package in ("", "/a", "/b", "/core", "/uso"):
        _write(repo / f"{_PKG}{package}/__init__.py", "")
    _write(repo / "apps/dump_agent_go/go.mod", "module m\n")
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


@pytest.mark.parametrize("script", ["33-fitness-cycles", "34-fitness-main-sequence"])
def test_gate_falha_alto_com_diretorio_de_src_sem_init(tmp_path: Path, script: str) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _baseline(repo, "fitness-main-sequence", "scores", {})
    _cycle_state(repo, env, dirty=False)
    _write(repo / f"{_PKG}/solto/fora.py", "from qltfit.a.x import usa\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, f"checks.d/{script}")

    assert rc == 2, output
    assert f"fitness_namespace_package dir={_PKG}/solto " in output


@pytest.mark.parametrize("script", ["33-fitness-cycles", "34-fitness-main-sequence"])
def test_gate_so_le_o_src_de_primeiro_nivel_do_pacote(tmp_path: Path, script: str) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-cycles", "violations", {})
    _baseline(repo, "fitness-main-sequence", "scores", {})
    _cycle_state(repo, env, dirty=False)
    _write(repo / "packages/fit/tests/src/solto/fora.py", "from qltfit.a.x import usa\n")
    _git(repo, env, "add", "-A")

    rc, output = _run(repo, env, f"checks.d/{script}")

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
    _baseline(repo, "fitness-main-sequence", "scores", {})
    _cycle_state(repo, env, dirty=False)
    _namespace_state(repo, env)
    for script in ("33-fitness-cycles", "34-fitness-main-sequence"):
        assert _run(repo, env, f"checks.d/{script}")[0] == 0, script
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


def _core_state(repo: Path, env: dict[str, str], concrete: int) -> None:
    protocols = "".join(
        f"class Porta{n}(Protocol):\n    def f(self) -> int: ...\n\n\n" for n in range(19)
    )
    _write(repo / f"{_PKG}/core/portas.py", f"from typing import Protocol\n\n\n{protocols}")
    functions = "".join(f"def impl{n}():\n    return {n}\n\n\n" for n in range(concrete))
    _write(repo / f"{_PKG}/core/impl.py", functions)
    for n in range(19):
        _write(repo / f"{_PKG}/uso/m{n}.py", "from qltfit.core.portas import Porta0\n")
    _git(repo, env, "add", "-A")


_CORE = f"{_PKG}/core::main-sequence::qltfit.core"


def test_gate_de_d_passa_na_tolerancia_falha_com_regressao_e_falha_com_baseline_encolhivel(
    tmp_path: Path,
) -> None:
    repo, env = _repo(tmp_path)
    script = "checks.d/34-fitness-main-sequence"
    _core_state(repo, env, concrete=0)
    _baseline(repo, "fitness-main-sequence", "scores", {_CORE: 100.0})
    rc, output = _run(repo, env, script)
    assert rc == 0, output

    _core_state(repo, env, concrete=1)
    rc, output = _run(repo, env, script)
    assert rc == 0, output

    _core_state(repo, env, concrete=19)
    rc, output = _run(repo, env, script)
    assert rc == 1, output
    regression = f"ratchet_regression tool=fitness-main-sequence key={_CORE} baseline=100"
    assert f"{regression} current=50" in output

    assert _run(repo, env, script, "update")[0] == 0
    assert _entries(repo, "fitness-main-sequence") == {_CORE: 50.0}
    _core_state(repo, env, concrete=0)
    rc, output = _run(repo, env, script)
    assert rc == 1, output
    assert f"ratchet_stale tool=fitness-main-sequence key={_CORE} baseline=50 current=100" in output


def test_update_do_gate_de_d_so_sobe_sem_aceite_explicito(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    script = "checks.d/34-fitness-main-sequence"
    _core_state(repo, env, concrete=1)
    _baseline(repo, "fitness-main-sequence", "scores", {_CORE: 100.0})
    assert _run(repo, env, script)[0] == 0

    rc, output = _run(repo, {**env, "RATCHET_ACCEPT_REGRESSION": "0"}, script, "update")
    assert rc == 0, output
    assert _entries(repo, "fitness-main-sequence") == {_CORE: 100.0}

    assert _run(repo, env, script, "update")[0] == 0
    assert _entries(repo, "fitness-main-sequence") == {_CORE: 95.0}


_COMMIT = ("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm")
_ACCEPTED = "quality/accepted-regressions.txt"


def _merge_ref_com_queda(repo: Path, env: dict[str, str], floor: str | None) -> None:
    _core_state(repo, env, concrete=0)
    _baseline(repo, "fitness-main-sequence", "scores", {_CORE: 100.0})
    _write(repo / _ACCEPTED, "# <tool> <key> <count or score floor> <reason>\n")
    _git(repo, env, "add", "-A")
    _git(repo, env, *_COMMIT, "base")
    _git(repo, env, "checkout", "-q", "-b", "pr")
    _core_state(repo, env, concrete=19)
    _baseline(repo, "fitness-main-sequence", "scores", {_CORE: 50.0})
    if floor is not None:
        line = f"fitness-main-sequence {_CORE} {floor} queda aceita no PR\n"
        _write(repo / _ACCEPTED, (repo / _ACCEPTED).read_text(encoding="utf-8") + line)
    _git(repo, env, "add", "-A")
    _git(repo, env, *_COMMIT, "pr")
    _git(repo, env, "checkout", "-q", "HEAD~1")
    _git(repo, env, *_COMMIT[:4], "merge", "-q", "--no-ff", "-m", "merge ref", "pr")


@pytest.mark.parametrize(("floor", "expected"), [("49.5", 0), ("50", 0), ("60", 1), (None, 1)])
def test_queda_de_d_contra_a_base_do_pr_so_passa_acima_do_piso_aceito(
    tmp_path: Path, floor: str | None, expected: int
) -> None:
    repo, env = _repo(tmp_path)
    _merge_ref_com_queda(repo, env, floor)

    rc, output = _run(
        repo, {**env, "GITHUB_BASE_REF": "develop"}, "checks.d/34-fitness-main-sequence"
    )

    assert rc == expected, output
    if expected:
        assert f"ratchet_regression tool=fitness-main-sequence key={_CORE} baseline=100" in output
        assert "ratchet_base_regression tool=fitness-main-sequence" in output


def test_componente_abaixo_do_minimo_fica_fora_do_gate_de_d(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "fitness-main-sequence", "scores", {})
    _cycle_state(repo, env, dirty=False)

    rc, output = _run(repo, env, "checks.d/34-fitness-main-sequence")

    assert rc == 0, output


def test_tolerancia_do_gate_e_a_mesma_da_cli() -> None:
    script = (_ROOT / "scripts/quality/checks.d/34-fitness-main-sequence.sh").read_text("utf-8")

    found = re.search(r"^tolerance=(\S+)$", script, re.MULTILINE)

    assert found is not None
    assert float(found.group(1)) == DEFAULT_TOLERANCE


def _go_fakes(repo: Path, env: dict[str, str]) -> None:
    fake = Path(env["FAKE_TOOL_DIR"])
    listing = {
        "Dir": str(repo / "apps/dump_agent_go/internal/q"),
        "ImportPath": "m/internal/q",
        "Name": "q",
        "GoFiles": [],
        "Imports": [],
        "Module": {"Path": "m"},
    }
    for goos in ("linux", "windows"):
        _write(fake / f"{goos}.list.json", json.dumps(listing))
    _write(fake / "facts.json", "[]")


def test_relatorio_noturno_imprime_secoes_e_grava_saida_pedida(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _cycle_state(repo, env, dirty=True)
    _git(repo, env, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "c")
    _go_fakes(repo, env)
    out = tmp_path / "relatorio.md"
    script = "nightly.d/60-fitness-report"

    rc, output = _run(repo, {**env, "FITNESS_REPORT_OUT": str(out)}, script)

    assert rc == 0, output
    assert "go_test_extrator dir=go" in output
    assert "- qltfit.a -> qltfit.b: 1 imports" in output
    assert out.read_text(encoding="utf-8").startswith("# Fitness de arquitetura")
    assert f"| {_PKG}/a/x.py | 1 |" in output


def _bare_path(tmp_path: Path) -> str:
    bare = tmp_path / "sysbin"
    bare.mkdir()
    for tool in ("bash", "dirname", "git"):
        found = shutil.which(tool)
        assert found is not None
        (bare / tool).symlink_to(found)
    return str(bare)


def test_relatorio_noturno_falha_se_o_teste_do_extrator_go_falha(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _go_fakes(repo, env)
    _write(Path(env["FAKE_TOOL_DIR"]) / "go-test.rc", "1\n")

    rc, output = _run(repo, env, "nightly.d/60-fitness-report")

    assert rc == 1, output
    assert "go_test_extrator dir=go" in output
    assert "fitness_go_test_failed dir=scripts/quality/fitness/go" in output
    assert "# Fitness de arquitetura" not in output


def test_relatorio_noturno_sem_go_falha_em_vez_de_pular(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)

    rc, output = _run(repo, {**env, "PATH": _bare_path(tmp_path)}, "nightly.d/60-fitness-report")

    assert rc == 2, output
    assert "fitness_toolchain_missing tool=go " in output


def test_relatorio_noturno_em_clone_raso_falha_em_vez_de_inflar_o_churn(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _git(repo, env, *_COMMIT, "primeiro")
    _cycle_state(repo, env, dirty=False)
    _git(repo, env, *_COMMIT, "segundo")
    shallow = tmp_path / "raso"
    _git(tmp_path, env, "clone", "-q", "--depth=1", f"file://{repo}", str(shallow))
    _go_fakes(shallow, env)

    rc, output = _run(shallow, env, "nightly.d/60-fitness-report")

    assert rc == 2, output
    assert "fitness_history_shallow " in output
    assert "# Fitness de arquitetura" not in output


def test_churn_do_relatorio_so_conta_commits_da_janela(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _cycle_state(repo, env, dirty=False)
    old = "2020-01-01T00:00:00"
    _git(repo, {**env, "GIT_AUTHOR_DATE": old, "GIT_COMMITTER_DATE": old}, *_COMMIT, "antigo")
    _write(repo / f"{_PKG}/b/z.py", "def nova():\n    return 1\n")
    _git(repo, env, "add", "-A")
    _git(repo, env, *_COMMIT, "recente")
    _go_fakes(repo, env)
    window = {**env, "FITNESS_CHURN_SINCE": "30 days ago"}

    rc, output = _run(repo, window, "nightly.d/60-fitness-report")

    assert rc == 0, output
    assert f"| {_PKG}/b/z.py | 1 | 1 | 1 |" in output
    assert f"| {_PKG}/a/x.py |" not in output


def test_job_heavy_busca_o_historico_completo_para_o_churn() -> None:
    workflow = _ROOT / ".github/workflows/quality-nightly.yml"
    heavy = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]["heavy"]
    steps = heavy["steps"]
    checkout = next(s for s in steps if s.get("uses", "").startswith("actions/checkout@"))

    assert checkout["with"]["fetch-depth"] == 0
