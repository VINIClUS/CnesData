"""Gates 30-mutmut de ponta a ponta (.sh, adapter, ratchet) com ferramentas falsas."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from scripts.quality.adapters.mutmut import SHARDS

_ROOT = Path(__file__).resolve().parents[2]
_VENV_BIN = Path(sys.executable).parent
_TOOLING = [
    "scripts/__init__.py",
    "scripts/quality/__init__.py",
    "scripts/quality/lib.sh",
    "scripts/quality/ratchet.py",
    "scripts/quality/adapters/__init__.py",
    "scripts/quality/adapters/mutmut.py",
    "scripts/quality/nightly.d/30-mutmut.sh",
]
_UV_SHIM = """#!/usr/bin/env bash
[ "$1" = run ] && shift
while [ "${1:-}" = --no-build ] || [ "${1:-}" = --project ]; do
  if [ "$1" = --project ]; then shift 2; else shift; fi
done
exec "$@"
"""
_FAKE_MUTMUT = """#!/usr/bin/env bash
case "$1" in
  run)
    if [ "${FAKE_SEED_SURVIVES:-0}" != 1 ] && grep -qxF "$FAKE_SEED_LINE" "$FAKE_SEED_FILE"; then
      printf 'FAILED %s::test_x - AssertionError\\n' "$FAKE_SEED_TESTS"
      printf 'failed to collect stats. runner returned 1\\n'
      exit 1
    fi
    printf 'Running mutation testing\\n' ;;
  results) cat "$FAKE_MUTMUT_RESULTS" ;;
esac
"""
_DOMAIN = SHARDS["cnes_domain"]
_PIPELINE = SHARDS["data_processor"]
_MUTMUT_KEY = f"{_DOMAIN.repo_root}/competencia.py::mutmut::cnes_domain.competencia"
_OTHER_SHARD_KEY = f"{_PIPELINE.repo_root}/pipeline/x.py::mutmut::data_processor.pipeline.x"
_NIGHTLY = _ROOT / ".github/workflows/quality-nightly.yml"
_PYPROJECT = '[tool.mutmut]\nsource_paths = ["src/cnes_domain", "src/data_processor"]\n'


def _write(path: Path, text: str, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)


def _repo(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    repo = tmp_path / "repo"
    for name in _TOOLING:
        _write(repo / name, (_ROOT / name).read_text(encoding="utf-8"), 0o755)
    _write(repo / "pyproject.toml", _PYPROJECT)
    for shard in (_DOMAIN, _PIPELINE):
        _write(repo / shard.repo_root / shard.seed.file, f"x = 1\n{shard.seed.anchor}\n")
    shim = tmp_path / "bin"
    for name, source in (("uv", _UV_SHIM), ("mutmut", _FAKE_MUTMUT)):
        _write(shim / name, source, 0o755)
    env = {
        "PATH": os.pathsep.join([str(shim), str(_VENV_BIN), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
        "MUTMUT_SHARD": "cnes_domain",
        "MUTMUT_MAX_CHILDREN": "1",
        "FAKE_SEED_FILE": f"src/cnes_domain/{_DOMAIN.seed.file}",
        "FAKE_SEED_LINE": _DOMAIN.seed.mutated,
        "FAKE_SEED_TESTS": _DOMAIN.seed.tests,
        "FAKE_MUTMUT_RESULTS": str(tmp_path / "results.txt"),
    }
    subprocess.run(["git", "init", "-q"], cwd=repo, env=env, check=True)  # noqa: S607
    subprocess.run(["git", "add", "-A"], cwd=repo, env=env, check=True)  # noqa: S607
    return repo, env


def _run(repo: Path, env: dict[str, str], script: str, **extra: str) -> tuple[int, str]:
    result = subprocess.run(  # noqa: S603 - gate versionado sob teste
        ["bash", f"scripts/quality/nightly.d/{script}.sh"],  # noqa: S607 - bash do PATH
        cwd=repo,
        env={**env, **extra},
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode, result.stdout + result.stderr


def _baseline(repo: Path, tool: str, entries: dict[str, float]) -> None:
    payload = {"tool": tool, "kind": "scores", "entries": entries}
    _write(repo / f"quality/baselines/{tool}.json", json.dumps(payload) + "\n")


def _mutmut_results(tmp_path: Path, killed: int, survived: int) -> None:
    statuses = ["killed"] * killed + ["survived"] * survived + ["skipped"]
    rows = (f"    cnes_domain.competencia.x_f__mutmut_{n}: {s}\n" for n, s in enumerate(statuses))
    _write(tmp_path / "results.txt", "".join(rows))


def test_mutmut_passa_na_baseline_e_falha_com_regressao_ou_baseline_encolhivel(
    tmp_path: Path,
) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "mutmut", {_MUTMUT_KEY: 50, _OTHER_SHARD_KEY: 80})

    _mutmut_results(tmp_path, killed=2, survived=2)
    rc, output = _run(repo, env, "30-mutmut")
    assert rc == 0, output
    assert "mutmut_seed_killed shard=cnes_domain" in output

    _mutmut_results(tmp_path, killed=1, survived=3)
    rc, output = _run(repo, env, "30-mutmut")
    assert rc == 1, output
    assert f"ratchet_regression tool=mutmut key={_MUTMUT_KEY} baseline=50 current=25" in output

    _mutmut_results(tmp_path, killed=3, survived=1)
    rc, output = _run(repo, env, "30-mutmut")
    assert rc == 1, output
    assert f"ratchet_stale tool=mutmut key={_MUTMUT_KEY} baseline=50 current=75" in output
    assert f"key={_OTHER_SHARD_KEY} " not in output


@pytest.mark.parametrize("baseline", [49.01, 50.99])
def test_mutmut_tolera_variacao_de_ate_um_ponto(tmp_path: Path, baseline: float) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "mutmut", {_MUTMUT_KEY: baseline, _OTHER_SHARD_KEY: 80})
    _mutmut_results(tmp_path, killed=2, survived=2)

    rc, output = _run(repo, env, "30-mutmut")

    assert rc == 0, output
    assert "ratchet_ok tool=mutmut entries=2" in output


@pytest.mark.parametrize(("baseline", "status"), [(51.01, "regression"), (48.99, "stale")])
def test_mutmut_acusa_variacao_acima_de_um_ponto(
    tmp_path: Path, baseline: float, status: str
) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "mutmut", {_MUTMUT_KEY: baseline, _OTHER_SHARD_KEY: 80})
    _mutmut_results(tmp_path, killed=2, survived=2)

    rc, output = _run(repo, env, "30-mutmut")

    assert rc == 1, output
    assert (
        f"ratchet_{status} tool=mutmut key={_MUTMUT_KEY} baseline={baseline:g} current=50" in output
    )


def test_mutmut_nao_gera_score_se_o_mutante_semeado_sobrevive(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "mutmut", {_MUTMUT_KEY: 50, _OTHER_SHARD_KEY: 80})
    _mutmut_results(tmp_path, killed=2, survived=2)

    rc, output = _run(repo, env, "30-mutmut", FAKE_SEED_SURVIVES="1")

    assert rc == 2, output
    assert "mutmut_seed_survived shard=cnes_domain" in output
    assert "ratchet_" not in output


def test_mutmut_recusa_execucao_incompleta(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, "mutmut", {_MUTMUT_KEY: 50, _OTHER_SHARD_KEY: 80})
    _write(tmp_path / "results.txt", "    cnes_domain.competencia.x_f__mutmut_1: not checked\n")

    rc, output = _run(repo, env, "30-mutmut")

    assert rc == 2, output
    assert "mutmut_incomplete shard=cnes_domain" in output


def test_mutmut_delegado_ao_job_proprio_nao_roda_nada(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)

    rc, output = _run(repo, env, "30-mutmut", QUALITY_SKIP_MUTATION="1")

    assert rc == 0, output
    assert output == "quality_check_delegated name=30-mutmut reason=QUALITY_SKIP_MUTATION\n"


def test_job_mutation_so_le_o_repo() -> None:
    jobs = yaml.safe_load(_NIGHTLY.read_text(encoding="utf-8"))["jobs"]
    mutation, heavy = jobs["mutation"], jobs["heavy"]
    steps = {step.get("name"): step for step in mutation["steps"]}

    assert mutation["permissions"] == {"contents": "read"}
    assert mutation["strategy"]["matrix"]["shard"] == ["cnes_domain", "data_processor"]
    assert mutation["strategy"]["fail-fast"] is False
    assert steps["Run mutmut shard"]["env"] == {"MUTMUT_SHARD": "${{ matrix.shard }}"}
    assert heavy["steps"][-1]["env"]["QUALITY_SKIP_MUTATION"] == "1"
