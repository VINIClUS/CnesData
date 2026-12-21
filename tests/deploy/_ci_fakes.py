"""Fakes das ferramentas dos scripts de CI na fronteira do PATH."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

from tests.deploy._static_fakes import (
    COGNITO_CLIENT_ID,
    COGNITO_DOMAIN,
    COGNITO_ISSUER,
    dist_tar,
    oidc_files,
)

ROOT = Path(__file__).resolve().parents[2]
GHCR = "ghcr.io/viniclus/cnesdata"
TREE = "a" * 40
DIGEST = "sha256:" + "1" * 64
RELEASE_DIGEST = "sha256:" + "2" * 64
ACCOUNT = "123456789012"
ECR = f"{ACCOUNT}.dkr.ecr.us-east-2.amazonaws.com/cnesdata-prod-processor"
TFVARS = f'{{"aws_account_id": "{ACCOUNT}"}}'
GHCR_TOKEN = "ghcr-token-only-on-stdin"  # noqa: S105 -- Fake token for the fake crane.
GHCR_STEPS = ("resolve", "ecr", "dashboard", "bundle", "sign")

FAKE = r"""#!/usr/bin/env bash
printf '%s %s\n' "$(basename "$0")" "$*" >> "$CALLS"
name="$(basename "$0")"
if [ -n "${GHCR_PRIVATE:-}" ] && [[ "$*" == *ghcr.io/* ]] \
  && ! grep -qs '^ghcr.io ' "${DOCKER_CONFIG:-/nonexistent}/config.json"; then
  echo "UNAUTHORIZED: authentication required" >&2
  exit 1
fi
PRINCIPAL="arn:aws:sts::123456789012:assumed-role/cnesdata-ci/jenkins"
case "$name" in
  crane)
    case "$1" in
      auth)
        secret="$(cat)"
        if [ -n "${DOCKER_CONFIG:-}" ]; then
          mkdir -p "$DOCKER_CONFIG"
          printf '%s %s\n' "$3" "$secret" >> "$DOCKER_CONFIG/config.json"
        fi ;;
      copy)
        printf 'Copying from %s to %s\n' "$2" "$3" >&2
        for _ in $(seq 300); do
          [ -z "${CRANE_COPY_GATE:-}" ] || [ -f "$CRANE_COPY_GATE" ] && break
          sleep 0.1
        done
        if [ "$CRANE_MODE" = name_unknown ]; then
          host="${3%%/*}"; repo="${3#*/}"; repo="${repo%%:*}"
          echo "PUT https://${host}/v2/${repo}/manifests/${3##*:}: NAME_UNKNOWN: The \
repository with name '${repo}' does not exist in the registry with id '${host%%.*}'" >&2
          exit 7
        fi
        printf '%s: digest: %s size: 1024\n' "$3" "$DIGEST" >&2
        touch "$FAKE_DIR/copied" ;;
      digest)
        host="${2%%/*}"
        denial="requested access to the resource is denied"
        [[ "$host" != *.dkr.ecr.* ]] || denial="User: arn:aws:sts::${host%%.*}:assumed-role/ci/s \
is not authorized to perform: ecr:BatchGetImage on resource: \
arn:aws:ecr:us-east-2:${host%%.*}:repository/${2#*/}"
        if [ -f "$FAKE_DIR/copied" ] && [ -n "${CRANE_LOST:-}" ]; then
          echo "GET https://${host}/v2/: UNAUTHORIZED: authentication required" >&2; exit 1
        fi
        if [ -f "$FAKE_DIR/copied" ]; then echo "$DIGEST"; exit 0; fi
        case "$CRANE_MODE" in
          present) echo "${CRANE_DIGEST:-$DIGEST}" ;;
          absent) echo "MANIFEST_UNKNOWN: manifest unknown" >&2; exit 1 ;;
          name_unknown) echo "GET https://${host}/v2/: NAME_UNKNOWN: repository does not \
exist in the registry with id '${host%%.*}'" >&2; exit 1 ;;
          *) echo "GET https://${host}/v2/: DENIED: ${denial}" >&2; exit 1 ;;
        esac ;;
    esac ;;
  buildctl)
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --metadata-file) printf '{"containerimage.digest":"%s"}' "$DIGEST" > "$2"; shift ;;
        --output) case "$2" in type=local,dest=*)
          dest="${2#type=local,dest=}"; mkdir -p "$dest/assets"
          printf '<html></html>' > "$dest/index.html" ;; esac; shift ;;
      esac
      shift
    done ;;
  oras)
    if [ "$1" = pull ] && [ -f "$FAKE_DIR/release.json" ]; then
      cp "$FAKE_DIR/release.json" "$4/"
    fi
    if [ "$1" = pull ] && [[ "$2" == */dashboard-dist@* ]] && [ -f "$FAKE_DIR/dist.tar" ]; then
      mkdir -p "$4" && cp "$FAKE_DIR/dist.tar" "$4/"
    fi
    while [ "$#" -gt 0 ]; do
      [ "$1" = --export-manifest ] && printf '{"manifest":1}' > "$2"
      shift
    done ;;
  aws-ra-env)
    if [ -n "${AWS_RA_FAIL:-}" ]; then
      echo "event=aws_ra_env_failed reason=missing_cert_file" >&2
      exit 2
    fi
    config="$(mktemp "${WORKSPACE_TMP:-$FAKE_DIR}/aws-ra-config.XXXXXX")"
    echo "$config" >> "$FAKE_DIR/ra-configs"
    printf 'export AWS_CONFIG_FILE=%q\n' "$config"
    echo "export AWS_ACCESS_KEY_ID=fake" ;;
  aws)
    if [ -n "${AWS_DENIED:-}" ]; then
      echo "An error occurred (AccessDeniedException) when calling the GetAuthorizationToken \
operation: User: ${PRINCIPAL} is not authorized to perform: ecr:GetAuthorizationToken" >&2
      exit 254
    fi
    echo "password" ;;
  tofu)
    error="Error: AccessDenied: User: ${PRINCIPAL} is not authorized to perform: \
iam:PassRole on resource: arn:aws:iam::123456789012:role/cnesdata-prod-processor"
    case "$*" in
      *"output -raw processor_repository_uri"*) printf '%s' "$ECR" ;;
      *"output -raw cognito_issuer"*) printf '%s' "$COGNITO_ISSUER" ;;
      *"output -raw cognito_client_id"*) printf '%s' "$COGNITO_CLIENT_ID" ;;
      *"output -raw cognito_domain"*) printf '%s' "$COGNITO_DOMAIN" ;;
      *"show -json"*) cat "$FAKE_DIR/plan.json" ;;
      *" plan "*)
        for arg in "$@"; do
          case "$arg" in
            -var-file=*)
              cp "${arg#-var-file=}" "$FAKE_DIR/seen-tfvars"
              stat -c %a "${arg#-var-file=}" > "$FAKE_DIR/seen-mode" ;;
            -out=*) printf 'binary-plan' > "${arg#-out=}" ;;
          esac
        done
        echo "PLANO_COMPLETO aws_account_id=123456789012"
        [ -z "${TOFU_PLAN_FAIL:-}" ] || { echo "$error" >&2; exit "$TOFU_PLAN_FAIL"; } ;;
      *" apply "*)
        printf 'aws_ecs_task_definition.x: Modifying...\n'
        printf 'Apply complete! Resources: 0 added, 1 changed, 0 destroyed.\n\n'
        printf 'Outputs:\n\napi_runtime_config = "SAIDA_SENSIVEL"\n'
        [ -z "${TOFU_APPLY_FAIL:-}" ] || { echo "$error" >&2; exit "$TOFU_APPLY_FAIL"; } ;;
    esac ;;
esac
"""

PY_FAKE = r"""#!/usr/bin/env bash
printf 'py %s\n' "$*" >> "$CALLS"
case "$2" in
  deploy.dashboard.publish) exit 0 ;;
  deploy.bundle)
    while [ "$#" -gt 0 ]; do
      [ "$1" = --out ] && mkdir -p "$2"
      shift
    done
    exit 0 ;;
esac
exec "$REAL_PYTHON" "$@"
"""


def fake_tools(tmp_path: Path, mode: str = "absent") -> dict[str, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("crane", "buildctl", "oras", "trivy", "aws-ra-env", "aws", "tofu", "sign-oci"):
        tool = bin_dir / name
        tool.write_text(FAKE)
        tool.chmod(0o755)
    return {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "CALLS": str(tmp_path / "calls"),
        "FAKE_DIR": str(tmp_path),
        "CRANE_MODE": mode,
        "DIGEST": DIGEST,
        "ECR": ECR,
        "OUT": str(tmp_path / "out"),
        "DEPLOY_PYTHON": sys.executable,
        "CNESDATA_GHCR": GHCR,
        "TREE": TREE,
        "COMMIT": "b" * 40,
        "HOME": str(tmp_path),
        "GHCR_USER": "robot",
        "GHCR_TOKEN": GHCR_TOKEN,
        "DOCKER_CONFIG": str(tmp_path / "ws@tmp/docker-config"),
    }


def run_script(
    script: str, env: dict[str, str], *args: str, cwd: Path = ROOT
) -> subprocess.CompletedProcess[str]:
    bash = shutil.which("bash")
    assert bash is not None
    return subprocess.run(  # noqa: S603 -- Executes the checked-in job script.
        [bash, str(ROOT / "deploy/ci" / script), *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def tool_calls(tmp_path: Path, tool: str) -> list[str]:
    lines = (tmp_path / "calls").read_text().splitlines()
    return [line.split(" ", 1)[1] for line in lines if line.split(" ", 1)[0] == tool]


def promote_env(tmp_path: Path, mode: str) -> dict[str, str]:
    out = tmp_path / "out"
    out.mkdir()
    (out / "tree").write_text(TREE + "\n")
    (out / "processor.ref").write_text(f"{GHCR}/data_processor@{DIGEST}\n")
    secret_dir = tmp_path / "ws@tmp/secretFiles/0b1c"
    secret_dir.mkdir(parents=True)
    tfvars = secret_dir / "file4821.tmp"
    tfvars.write_text(TFVARS)
    (tmp_path / "dist.tar").write_bytes(dist_tar(oidc_files()))
    return fake_tools(tmp_path, mode) | {
        "AWS_RA_CERT_FILE": "c",
        "AWS_RA_KEY_FILE": "k",
        "CNESDATA_AWS_REGION": "us-east-2",
        "CNESDATA_TOFU_BACKEND_BUCKET": "state-bucket",
        "PROD_TFVARS": str(tfvars),
        "WORKSPACE_TMP": str(tmp_path / "ws@tmp"),
        "COGNITO_ISSUER": COGNITO_ISSUER,
        "COGNITO_CLIENT_ID": COGNITO_CLIENT_ID,
        "COGNITO_DOMAIN": COGNITO_DOMAIN,
    }


def release_record() -> dict[str, object]:
    return {
        "schema_version": 1,
        "tree": TREE,
        "commit": "b" * 40,
        "images": {
            "central_api": f"{GHCR}/central_api@sha256:{'3' * 64}",
            "data_processor": f"{GHCR}/data_processor@{DIGEST}",
            "dashboard_dist": f"{GHCR}/dashboard-dist@sha256:{'4' * 64}",
        },
    }


def run_git(cwd: Path, env: dict[str, str], *args: str) -> str:
    git = shutil.which("git")
    assert git is not None
    return subprocess.run(  # noqa: S603 -- Fixture repository in tmp_path.
        [git, *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
