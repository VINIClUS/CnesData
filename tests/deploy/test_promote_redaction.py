"""promote.sh: o console do job sai sem o account id da AWS, em tempo real e com o status."""

from __future__ import annotations

import os
import select
import shutil
import subprocess
import sys
import time
from typing import IO, TYPE_CHECKING

import pytest

from tests.deploy._ci_fakes import ACCOUNT, DIGEST, ECR, ROOT, promote_env, run_script

if TYPE_CHECKING:
    from pathlib import Path

PRINCIPAL = "arn:aws:sts::<aws_account>:assumed-role/cnesdata-ci/jenkins"
CLIENT_ERROR = (
    "botocore.exceptions.ClientError: An error occurred (AccessDenied) when calling the "
    "PutObject operation: User: arn:aws:sts::123456789012:assumed-role/cnesdata-ci/jenkins "
    "is not authorized to perform: s3:PutObject on resource: "
    "arn:aws:kms:us-east-2:123456789012:key/k"
)

PY_DENIED = r"""#!/usr/bin/env bash
case "$2" in
  deploy.dashboard.publish | deploy.smoke | deploy.dashboard.rollback)
    printf 'Traceback (most recent call last):\n%s\n' "$CLIENT_ERROR" >&2
    exit 1 ;;
esac
exec "$REAL_PYTHON" "$@"
"""


def _seen_before_deadline(stream: IO[bytes], needle: bytes, seconds: float) -> bool:
    seen = b""
    deadline = time.monotonic() + seconds
    while needle not in seen:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([stream], [], [], remaining)[0]:
            return False
        chunk = os.read(stream.fileno(), 4096)
        if not chunk:
            return False
        seen += chunk
    return True


def test_log_do_crane_copy_chega_ao_console_antes_do_fim_da_copia(tmp_path: Path) -> None:
    gate = tmp_path / "copy-gate"
    env = promote_env(tmp_path, "absent") | {"CRANE_COPY_GATE": str(gate)}
    bash = shutil.which("bash")
    assert bash is not None
    with subprocess.Popen(  # noqa: S603 -- Executes the checked-in job script.
        [bash, str(ROOT / "deploy/ci/promote.sh"), "ecr"], cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as process:
        assert process.stderr is not None
        try:
            streamed = _seen_before_deadline(process.stderr, b"Copying from", 10.0)
        finally:
            gate.touch()
        stdout, stderr = process.communicate(timeout=60)
    assert streamed
    assert process.returncode == 0, stderr
    assert ACCOUNT.encode() not in stdout + stderr


@pytest.mark.parametrize("step", ["plan", "apply"])
def test_erro_do_tofu_sai_sem_o_account_id_com_o_status_e_a_mensagem(
    tmp_path: Path, step: str
) -> None:
    env = promote_env(tmp_path, "absent") | {f"TOFU_{step.upper()}_FAIL": "3"}
    (tmp_path / "out/tfplan").write_text("binary-plan")
    result = run_script("promote.sh", env, step)
    assert result.returncode == 3, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    assert f"Error: AccessDenied: User: {PRINCIPAL} is not authorized" in result.stderr
    assert "arn:aws:iam::<aws_account>:role/cnesdata-prod-processor" in result.stderr


def test_acesso_negado_do_aws_cli_sai_sem_o_account_id_com_o_status(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent") | {"AWS_DENIED": "1"}
    result = run_script("promote.sh", env, "ecr")
    assert result.returncode == 254, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    denied = f"GetAuthorizationToken operation: User: {PRINCIPAL} is not authorized"
    assert "(AccessDeniedException) when calling the" in result.stderr
    assert denied in result.stderr


@pytest.mark.parametrize("step", ["dashboard", "smoke-release", "rollback-dashboard"])
def test_acesso_negado_do_boto3_sai_sem_o_account_id_com_o_status(
    tmp_path: Path, step: str
) -> None:
    python = tmp_path / "python"
    python.write_text(PY_DENIED)
    python.chmod(0o755)
    env = promote_env(tmp_path, "absent") | {
        "DEPLOY_PYTHON": str(python), "REAL_PYTHON": sys.executable, "CLIENT_ERROR": CLIENT_ERROR,
    }
    (tmp_path / "out/dashboard-previous.json").write_text("{}")
    (tmp_path / "out/ecr.ref").write_text(f"{ECR}@{DIGEST}\n")
    result = run_script("promote.sh", env, step)
    assert result.returncode == 1, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    denied = f"(AccessDenied) when calling the PutObject operation: User: {PRINCIPAL} is not"
    assert denied in result.stderr
    assert "arn:aws:kms:us-east-2:<aws_account>:key/k" in result.stderr
