"""Passos do promote que tocam o GHCR privado: login antes, token só no stdin."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from tests.deploy._ci_fakes import (
    DIGEST,
    GHCR,
    GHCR_STEPS,
    GHCR_TOKEN,
    PY_FAKE,
    RELEASE_DIGEST,
    TREE,
    promote_env,
    release_record,
    run_script,
)


def _ghcr_env(tmp_path: Path, step: str) -> dict[str, str]:
    """GHCR privado: o fake nega todo ref ghcr.io/ sem login no DOCKER_CONFIG do passo."""
    env = promote_env(tmp_path, "absent")
    python = tmp_path / "bin/deploy-python"
    python.write_text(PY_FAKE)
    python.chmod(0o755)
    out = tmp_path / "out"
    (out / "release").mkdir()
    (out / "release/release.json").write_text(json.dumps(release_record()))
    (out / "bundle.ref").write_text(f"{GHCR}/promotion@{DIGEST}\n")
    env |= {
        "GHCR_PRIVATE": "1",
        "DEPLOY_PYTHON": str(python),
        "REAL_PYTHON": sys.executable,
        "COSIGN_KEY_FILE": "cosign.key",
        "COSIGN_PASSWORD": "p",
    }
    if step == "resolve":
        (tmp_path / "release.json").write_text(json.dumps(release_record()))
        env |= {"CRANE_MODE": "present", "CRANE_DIGEST": RELEASE_DIGEST, "RELEASE_TREE": TREE}
    return env


@pytest.mark.parametrize("step", GHCR_STEPS)
def test_passo_que_toca_o_ghcr_privado_faz_login_antes(tmp_path: Path, step: str) -> None:
    env = _ghcr_env(tmp_path, step)
    result = run_script("promote.sh", env, step)
    assert result.returncode == 0, result.stderr
    calls = (tmp_path / "calls").read_text().splitlines()
    login = calls.index("crane auth login ghcr.io -u robot --password-stdin")
    registry = [index for index, call in enumerate(calls) if f"{GHCR}/" in call]
    assert registry
    assert login < min(registry)
    assert GHCR_TOKEN not in "\n".join(calls) + result.stdout + result.stderr
    config = Path(env["DOCKER_CONFIG"], "config.json").read_text()
    assert f"ghcr.io {GHCR_TOKEN}" in config.splitlines()


@pytest.mark.parametrize("missing", ["GHCR_TOKEN", "DOCKER_CONFIG"])
@pytest.mark.parametrize("step", GHCR_STEPS)
def test_passo_do_ghcr_sem_credencial_falha_antes_do_registry(
    tmp_path: Path, step: str, missing: str
) -> None:
    env = _ghcr_env(tmp_path, step)
    del env[missing]
    result = run_script("promote.sh", env, step)
    assert result.returncode != 0
    assert f"env_missing name={missing}" in result.stderr
    calls = tmp_path / "calls"
    assert not calls.exists() or f"{GHCR}/" not in calls.read_text()
