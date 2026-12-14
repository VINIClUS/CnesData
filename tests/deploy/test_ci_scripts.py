"""Scripts dos jobs: ferramentas de registry, buildctl, tofu e aws na fronteira do PATH."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
GHCR = "ghcr.io/viniclus/cnesdata"
TREE = "a" * 40
DIGEST = "sha256:" + "1" * 64
ECR = "123456789012.dkr.ecr.us-east-2.amazonaws.com/cnesdata-prod-processor"
TFVARS = '{"aws_account_id": "123456789012"}'

FAKE = r"""#!/usr/bin/env bash
printf '%s %s\n' "$(basename "$0")" "$*" >> "$CALLS"
name="$(basename "$0")"
case "$name" in
  crane)
    case "$1" in
      auth) cat > /dev/null ;;
      copy) touch "$FAKE_DIR/copied" ;;
      digest)
        if [ -f "$FAKE_DIR/copied" ]; then echo "$DIGEST"; exit 0; fi
        case "$CRANE_MODE" in
          present) echo "${CRANE_DIGEST:-$DIGEST}" ;;
          absent) echo "MANIFEST_UNKNOWN: manifest unknown" >&2; exit 1 ;;
          *) echo "DENIED: requested access to the resource is denied" >&2; exit 1 ;;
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
    while [ "$#" -gt 0 ]; do
      [ "$1" = --export-manifest ] && printf '{"manifest":1}' > "$2"
      shift
    done ;;
  aws-ra-env) echo "export AWS_ACCESS_KEY_ID=fake" ;;
  aws) echo "password" ;;
  tofu)
    case "$*" in
      *"output -raw processor_repository_uri"*) printf '%s' "$ECR" ;;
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
        [ -z "${TOFU_PLAN_FAIL:-}" ] || exit 1 ;;
      *" apply "*)
        printf 'aws_ecs_task_definition.x: Modifying...\n'
        printf 'Apply complete! Resources: 0 added, 1 changed, 0 destroyed.\n\n'
        printf 'Outputs:\n\napi_runtime_config = "SAIDA_SENSIVEL"\n'
        [ -z "${TOFU_APPLY_FAIL:-}" ] || exit 1 ;;
    esac ;;
esac
"""


def _tools(tmp_path: Path, mode: str = "absent") -> dict[str, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("crane", "buildctl", "oras", "trivy", "aws-ra-env", "aws", "tofu"):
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
    }


def _run(script: str, env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    bash = shutil.which("bash")
    assert bash is not None
    return subprocess.run(  # noqa: S603 -- Executes the checked-in job script.
        [bash, str(ROOT / "deploy/ci" / script), *args], cwd=ROOT, env=env,
        capture_output=True, text=True, timeout=60, check=False,
    )


def _calls(tmp_path: Path, tool: str) -> list[str]:
    lines = (tmp_path / "calls").read_text().splitlines()
    return [line.split(" ", 1)[1] for line in lines if line.split(" ", 1)[0] == tool]


@pytest.mark.parametrize(("mode", "expected"), [("absent", "absent"), ("present", "present")])
def test_estado_da_release_por_tree(tmp_path: Path, mode: str, expected: str) -> None:
    result = _run("build.sh", _tools(tmp_path, mode), "state")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected
    assert _calls(tmp_path, "crane") == [f"digest {GHCR}/release:tree-{TREE}"]


def test_estado_falha_fechado_quando_o_registry_nega(tmp_path: Path) -> None:
    result = _run("build.sh", _tools(tmp_path, "denied"), "state")
    assert result.returncode != 0
    assert "registry_error" in result.stderr


def test_imagem_com_sbom_provenance_patch_level_e_push_por_tree(tmp_path: Path) -> None:
    env = _tools(tmp_path) | {"OS_PATCH_LEVEL": "2026-12-15-jenkins-7"}
    result = _run("build.sh", env, "image", "central_api", "production")
    assert result.returncode == 0, result.stderr
    call = _calls(tmp_path, "buildctl")[0]
    for flag in ("--local dockerfile=apps/central_api", "--opt target=production",
                 "--opt attest:sbom=", "--opt attest:provenance=mode=max",
                 "--opt build-arg:OS_PATCH_LEVEL=2026-12-15-jenkins-7",
                 f"name={GHCR}/central_api:tree-{TREE},push=true"):
        assert flag in call
    ref = (tmp_path / "out/central_api.ref").read_text().strip()
    assert ref == f"{GHCR}/central_api@{DIGEST}"


def test_dist_exportado_vira_tar_e_artefato_oci_por_digest(tmp_path: Path) -> None:
    result = _run("build.sh", _tools(tmp_path), "dist")
    assert result.returncode == 0, result.stderr
    assert "--opt target=dist" in _calls(tmp_path, "buildctl")[0]
    with tarfile.open(tmp_path / "out/dist.tar") as archive:
        assert "./index.html" in archive.getnames()
    expected = hashlib.sha256(b'{"manifest":1}').hexdigest()
    ref = (tmp_path / "out/dashboard_dist.ref").read_text().strip()
    assert ref == f"{GHCR}/dashboard-dist@sha256:{expected}"


def test_scan_exige_digest_e_aplica_a_politica(tmp_path: Path) -> None:
    env = _tools(tmp_path)
    assert _run("build.sh", env, "scan", f"{GHCR}/central_api:latest").returncode != 0
    result = _run("build.sh", env, "scan", f"{GHCR}/central_api@{DIGEST}")
    assert result.returncode == 0, result.stderr
    call = _calls(tmp_path, "trivy")[0]
    for flag in ("--severity CRITICAL,HIGH", "--ignore-unfixed", "--exit-code 1",
                 "--ignorefile .trivyignore"):
        assert flag in call


def _refs(tmp_path: Path) -> None:
    out = tmp_path / "out"
    out.mkdir(exist_ok=True)
    for name in ("central_api", "data_processor"):
        (out / f"{name}.ref").write_text(f"{GHCR}/{name}@{DIGEST}\n")
    (out / "dashboard_dist.ref").write_text(f"{GHCR}/dashboard-dist@{DIGEST}\n")


def test_release_por_tree_e_gravado_por_ultimo_e_so_uma_vez(tmp_path: Path) -> None:
    _refs(tmp_path)
    result = _run("build.sh", _tools(tmp_path), "release")
    assert result.returncode == 0, result.stderr
    push = _calls(tmp_path, "oras")[0]
    assert push.startswith(f"push {GHCR}/release:tree-{TREE} ")
    assert "release.json:" in push
    assert "compose.yaml:" in push
    record = json.loads((tmp_path / "out/release/release.json").read_text())
    assert record["images"]["central_api"] == f"{GHCR}/central_api@{DIGEST}"


def test_release_ja_presente_nao_e_sobrescrito(tmp_path: Path) -> None:
    _refs(tmp_path)
    result = _run("build.sh", _tools(tmp_path, "present"), "release")
    assert result.returncode != 0
    assert "release=already_present" in result.stderr


def _promote_env(tmp_path: Path, mode: str) -> dict[str, str]:
    out = tmp_path / "out"
    out.mkdir()
    (out / "tree").write_text(TREE + "\n")
    (out / "processor.ref").write_text(f"{GHCR}/data_processor@{DIGEST}\n")
    secret_dir = tmp_path / "ws@tmp/secretFiles/0b1c"
    secret_dir.mkdir(parents=True)
    tfvars = secret_dir / "file4821.tmp"
    tfvars.write_text(TFVARS)
    return _tools(tmp_path, mode) | {
        "AWS_RA_CERT_FILE": "c", "AWS_RA_KEY_FILE": "k", "CNESDATA_AWS_REGION": "us-east-2",
        "CNESDATA_TOFU_BACKEND_BUCKET": "state-bucket", "PROD_TFVARS": str(tfvars),
        "WORKSPACE_TMP": str(tmp_path / "ws@tmp"),
    }


def test_ecr_copia_o_processor_com_tag_da_tree_e_confere_o_digest(tmp_path: Path) -> None:
    result = _run("promote.sh", _promote_env(tmp_path, "absent"), "ecr")
    assert result.returncode == 0, result.stderr
    assert f"copy {GHCR}/data_processor@{DIGEST} {ECR}:tree-{TREE}" in _calls(tmp_path, "crane")
    assert (tmp_path / "out/ecr.ref").read_text().strip() == f"{ECR}@{DIGEST}"


def test_ecr_com_tag_da_tree_em_outro_digest_e_recusado(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "present") | {"CRANE_DIGEST": "sha256:" + "9" * 64}
    result = _run("promote.sh", env, "ecr")
    assert result.returncode != 0
    assert "ecr=digest_mismatch" in result.stderr
    assert not any(call.startswith("copy ") for call in _calls(tmp_path, "crane"))


def _plan(actions: list[str]) -> str:
    change = {"address": "aws_s3_bucket.x", "type": "aws_s3_bucket", "mode": "managed",
              "change": {"actions": actions}}
    return json.dumps({"format_version": "1.2", "resource_changes": [change]})


def test_plan_passa_copia_json_do_tfvars_e_so_o_digest_do_processor(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent")
    (tmp_path / "plan.json").write_text(_plan(["update"]))
    result = _run("promote.sh", env, "plan")
    assert result.returncode == 0, result.stderr
    copy = f"{env['WORKSPACE_TMP']}/prod.tfvars.json"
    plan = next(call for call in _calls(tmp_path, "tofu") if " plan " in call)
    assert f"-var-file={copy} -var image_digest={DIGEST} -out=" in plan
    assert (tmp_path / "seen-tfvars").read_text() == TFVARS
    assert (tmp_path / "seen-mode").read_text().strip() == "600"
    assert not Path(copy).exists()
    assert "plan_change action=update address=aws_s3_bucket.x" in result.stdout


def test_plan_grava_tfplan_e_plan_json_privados_e_so_imprime_o_resumo(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent")
    (tmp_path / "plan.json").write_text(_plan(["update"]))
    result = _run("promote.sh", env, "plan")
    assert result.returncode == 0, result.stderr
    for name in ("tfplan", "plan.json", "plan-summary.txt"):
        assert stat.S_IMODE((tmp_path / "out" / name).stat().st_mode) == 0o600, name
    assert "PLANO_COMPLETO" not in result.stdout + result.stderr
    assert "plan_guard=accepted" in result.stdout


def test_apply_imprime_so_o_resultado_sem_as_saidas(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent")
    (tmp_path / "out/tfplan").write_text("binary-plan")
    result = _run("promote.sh", env, "apply")
    assert result.returncode == 0, result.stderr
    assert "Apply complete! Resources: 0 added, 1 changed, 0 destroyed." in result.stdout
    assert "SAIDA_SENSIVEL" not in result.stdout + result.stderr


def test_apply_que_falha_falha_o_passo(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent") | {"TOFU_APPLY_FAIL": "1"}
    (tmp_path / "out/tfplan").write_text("binary-plan")
    result = _run("promote.sh", env, "apply")
    assert result.returncode != 0


def test_plan_que_falha_apaga_a_copia_do_tfvars(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent") | {"TOFU_PLAN_FAIL": "1"}
    result = _run("promote.sh", env, "plan")
    assert result.returncode != 0
    copy = Path(env["WORKSPACE_TMP"], "prod.tfvars.json")
    plan = next(call for call in _calls(tmp_path, "tofu") if " plan " in call)
    assert f"-var-file={copy} " in plan
    assert (tmp_path / "seen-tfvars").read_text() == TFVARS
    assert not copy.exists()


def test_plan_sem_workspace_tmp_falha_fechado(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent")
    del env["WORKSPACE_TMP"]
    result = _run("promote.sh", env, "plan")
    assert result.returncode != 0
    assert "env_missing name=WORKSPACE_TMP" in result.stderr


def test_plan_sem_o_var_file_falha_fechado(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent") | {"PROD_TFVARS": str(tmp_path / "ausente.json")}
    result = _run("promote.sh", env, "plan")
    assert result.returncode != 0
    assert "prod_tfvars=missing" in result.stderr
    assert not (tmp_path / "calls").exists() or not _calls(tmp_path, "tofu")


def test_plan_recusado_pela_guarda_falha_o_passo(tmp_path: Path) -> None:
    env = _promote_env(tmp_path, "absent")
    (tmp_path / "plan.json").write_text(_plan(["delete"]))
    result = _run("promote.sh", env, "plan")
    assert result.returncode != 0
    assert "plan_guard=refused address=aws_s3_bucket.x reason=delete" in result.stdout


def test_canal_do_dumpagent_nao_roda_em_dry_run(tmp_path: Path) -> None:
    env = _tools(tmp_path) | {"TAG": "dumpagent-go-v0.1.3", "DRY_RUN": "true"}
    result = _run("dumpagent.sh", env, "r2-channel")
    assert result.returncode != 0
    assert "channel=dry_run" in result.stderr
