"""quality-kit: instala o ratchet num repo git sem projeto uv e nunca sobrescreve."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_INSTALL = _ROOT / "quality-kit/install.sh"
_CHECK = "scripts/quality/checks.d/10-fixme.sh"
_LEAKED = (
    "GITHUB_BASE_REF",
    "GITHUB_STEP_SUMMARY",
    "RATCHET_MODE",
    "RATCHET_ACCEPT_REGRESSION",
    "VIRTUAL_ENV",
)


def _run(cwd: Path, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
    base = {key: value for key, value in os.environ.items() if key not in _LEAKED}
    return subprocess.run(  # noqa: S603 - bash e git locais sobre repo temporário
        args, cwd=cwd, capture_output=True, text=True, check=False, env={**base, **env}
    )


def _target(tmp_path: Path) -> Path:
    repo = tmp_path / "repo alvo"
    repo.mkdir()
    assert _run(repo, "git", "init", "-q").returncode == 0
    return repo


def _install(repo: Path) -> subprocess.CompletedProcess[str]:
    return _run(_ROOT, "bash", str(_INSTALL), str(repo))


def _files(repo: Path) -> dict[str, str]:
    return {
        str(path.relative_to(repo)): path.read_text(encoding="utf-8")
        for path in repo.rglob("*")
        if path.is_file() and ".git" not in path.parts
    }


def _installed_with_legacy(tmp_path: Path) -> Path:
    repo = _target(tmp_path)
    assert _install(repo).returncode == 0
    (repo / "legado.txt").write_text("FIXME\n", encoding="utf-8")
    assert _run(repo, "bash", _CHECK, RATCHET_MODE="init").returncode == 0
    return repo


def test_copia_o_nucleo_versionado_e_cria_o_layout(tmp_path: Path) -> None:
    repo = _target(tmp_path)

    assert _install(repo).returncode == 0

    for name in ("ratchet.py", "lib.sh", "run_checks.sh"):
        committed = _run(_ROOT, "git", "show", f"HEAD:scripts/quality/{name}").stdout
        assert (repo / "scripts/quality" / name).read_text(encoding="utf-8") == committed
    assert (repo / "scripts/quality/nightly.d/.gitkeep").is_file()
    assert (repo / "quality/baselines/.gitkeep").is_file()


def test_baseline_atual_passa_com_o_selftest_instalado(tmp_path: Path) -> None:
    repo = _installed_with_legacy(tmp_path)

    result = _run(repo, "bash", "scripts/quality/run_checks.sh", "scripts/quality/checks.d")

    assert result.returncode == 0, result.stdout + result.stderr
    assert "quality_check name=00-selftest rc=0" in result.stdout
    assert "quality_check name=10-fixme rc=0" in result.stdout


def test_regressao_semeada_falha(tmp_path: Path) -> None:
    repo = _installed_with_legacy(tmp_path)
    (repo / "novo.txt").write_text("FIXME\n", encoding="utf-8")

    result = _run(repo, "bash", _CHECK)

    assert result.returncode == 1
    assert "ratchet_regression tool=fixme key=novo.txt::fixme-marker::file" in result.stderr


def test_baseline_encolhivel_falha(tmp_path: Path) -> None:
    repo = _installed_with_legacy(tmp_path)
    (repo / "legado.txt").unlink()

    result = _run(repo, "bash", _CHECK)

    assert result.returncode == 1
    assert "ratchet_stale tool=fixme key=legado.txt::fixme-marker::file" in result.stderr


@pytest.mark.parametrize("existente", ["scripts/quality/lib.sh", "scripts/quality/checks.d"])
def test_recusa_sobrescrever_sem_escrever_nada(tmp_path: Path, existente: str) -> None:
    repo = _target(tmp_path)
    alvo = repo / existente
    if alvo.name == "checks.d":
        alvo = alvo / "10-fixme.sh"
    alvo.parent.mkdir(parents=True)
    alvo.write_text("do repo\n", encoding="utf-8")
    antes = _files(repo)

    result = _install(repo)

    assert result.returncode != 0
    assert "quality_kit_refused" in result.stderr
    assert _files(repo) == antes


def test_recusa_alvo_que_nao_e_raiz_de_repo_git(tmp_path: Path) -> None:
    result = _install(tmp_path)

    assert result.returncode != 0
    assert "quality_kit_target_invalid" in result.stderr
