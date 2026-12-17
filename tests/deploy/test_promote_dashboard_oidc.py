"""Passo dashboard do promote: OIDC do dist conferido com os outputs do tofu antes de publicar."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING

from tests.deploy._ci_fakes import ACCOUNT, PY_FAKE, promote_env, release_record, run_script

if TYPE_CHECKING:
    from pathlib import Path

GUARD = "deploy.dashboard.oidc"
PUBLISH = "deploy.dashboard.publish"


def _dashboard_env(tmp_path: Path) -> dict[str, str]:
    env = promote_env(tmp_path, "absent")
    python = tmp_path / "bin/deploy-python"
    python.write_text(PY_FAKE)
    python.chmod(0o755)
    (tmp_path / "out/release").mkdir()
    (tmp_path / "out/release/release.json").write_text(json.dumps(release_record()))
    return env | {"DEPLOY_PYTHON": str(python), "REAL_PYTHON": sys.executable}


def _modules(tmp_path: Path) -> list[str]:
    calls = (tmp_path / "calls").read_text().splitlines()
    return [call.split()[2] for call in calls if call.startswith("py -m deploy.dashboard.")]


def test_dashboard_confere_o_oidc_do_dist_antes_de_publicar(tmp_path: Path) -> None:
    result = run_script("promote.sh", _dashboard_env(tmp_path), "dashboard")
    assert result.returncode == 0, result.stderr
    assert _modules(tmp_path) == [GUARD, PUBLISH]
    assert "dashboard_oidc=ok names=VITE_OIDC_AUTHORITY," in result.stdout


def test_dashboard_com_cognito_recriado_nao_publica(tmp_path: Path) -> None:
    env = _dashboard_env(tmp_path) | {"COGNITO_CLIENT_ID": "9z8y7x6w5v4u3t2s1r0q9p8o7n"}
    result = run_script("promote.sh", env, "dashboard")
    assert result.returncode != 0
    assert "dashboard_oidc=mismatch names=VITE_OIDC_CLIENT_ID" in result.stderr
    assert _modules(tmp_path) == [GUARD]


def test_dashboard_com_output_ausente_falha_fechado(tmp_path: Path) -> None:
    env = _dashboard_env(tmp_path) | {"COGNITO_DOMAIN": ""}
    result = run_script("promote.sh", env, "dashboard")
    assert result.returncode != 0
    assert "dashboard_oidc=mismatch names=VITE_OIDC_DOMAIN" in result.stderr
    assert PUBLISH not in _modules(tmp_path)


def test_guarda_do_dashboard_nao_imprime_o_account_id(tmp_path: Path) -> None:
    issuer = f"arn:aws:cognito-idp:us-east-2:{ACCOUNT}:userpool/us-east-2_aBcD3fGh1"
    env = _dashboard_env(tmp_path) | {"COGNITO_ISSUER": issuer}
    result = run_script("promote.sh", env, "dashboard")
    assert result.returncode != 0
    assert "dashboard_oidc=mismatch names=VITE_OIDC_AUTHORITY" in result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
