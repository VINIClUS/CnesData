"""Scripts dos jobs: ferramentas de registry, buildctl, tofu e aws na fronteira do PATH."""

from __future__ import annotations

import hashlib
import json
import stat
import tarfile
from pathlib import Path

import pytest

from tests.deploy._ci_fakes import (
    ACCOUNT,
    DIGEST,
    ECR,
    FAKE,
    GHCR,
    RELEASE_DIGEST,
    ROOT,
    TFVARS,
    TREE,
    fake_tools,
    promote_env,
    release_record,
    run_git,
    run_script,
    tool_calls,
)


@pytest.mark.parametrize(("mode", "expected"), [("absent", "absent"), ("present", "present")])
def test_estado_da_release_por_tree(tmp_path: Path, mode: str, expected: str) -> None:
    result = run_script("build.sh", fake_tools(tmp_path, mode), "state")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected
    assert tool_calls(tmp_path, "crane") == [f"digest {GHCR}/release:tree-{TREE}"]


def test_estado_falha_fechado_quando_o_registry_nega(tmp_path: Path) -> None:
    result = run_script("build.sh", fake_tools(tmp_path, "denied"), "state")
    assert result.returncode != 0
    assert "registry_error" in result.stderr


def test_imagem_com_sbom_provenance_patch_level_e_push_por_tree(tmp_path: Path) -> None:
    env = fake_tools(tmp_path) | {"OS_PATCH_LEVEL": "2026-12-15-jenkins-7"}
    result = run_script("build.sh", env, "image", "central_api", "production")
    assert result.returncode == 0, result.stderr
    call = tool_calls(tmp_path, "buildctl")[0]
    for flag in (
        "--local dockerfile=apps/central_api",
        "--opt target=production",
        "--opt attest:sbom=",
        "--opt attest:provenance=mode=max",
        "--opt build-arg:OS_PATCH_LEVEL=2026-12-15-jenkins-7",
        f"name={GHCR}/central_api:tree-{TREE},push=true",
    ):
        assert flag in call
    ref = (tmp_path / "out/central_api.ref").read_text().strip()
    assert ref == f"{GHCR}/central_api@{DIGEST}"


def test_dist_exportado_vira_tar_e_artefato_oci_por_digest(tmp_path: Path) -> None:
    result = run_script("build.sh", fake_tools(tmp_path), "dist")
    assert result.returncode == 0, result.stderr
    assert "target=dist" in tool_calls(tmp_path, "buildctl")[-1].split()
    with tarfile.open(tmp_path / "out/dist.tar") as archive:
        assert "./index.html" in archive.getnames()
    expected = hashlib.sha256(b'{"manifest":1}').hexdigest()
    ref = (tmp_path / "out/dashboard_dist.ref").read_text().strip()
    assert ref == f"{GHCR}/dashboard-dist@sha256:{expected}"


def test_dist_build_vai_so_para_o_cache_antes_do_pull_do_dist_test(tmp_path: Path) -> None:
    """O buildkitd de 1 GiB não comporta o vite junto com o pull da imagem do dist-test."""
    result = run_script("build.sh", fake_tools(tmp_path), "dist")
    assert result.returncode == 0, result.stderr
    calls = [call.split() for call in tool_calls(tmp_path, "buildctl")]
    assert len(calls) == 2
    cache, dist = calls
    assert "target=dist-build" in cache
    assert "--output" not in cache
    assert "target=dist" in dist
    assert dist[dist.index("--output") + 1] == f"type=local,dest={tmp_path}/out/dist"


def test_scan_exige_digest_e_aplica_a_politica(tmp_path: Path) -> None:
    env = fake_tools(tmp_path)
    assert run_script("build.sh", env, "scan", f"{GHCR}/central_api:latest").returncode != 0
    result = run_script("build.sh", env, "scan", f"{GHCR}/central_api@{DIGEST}")
    assert result.returncode == 0, result.stderr
    call = tool_calls(tmp_path, "trivy")[0]
    for flag in (
        "--severity CRITICAL,HIGH",
        "--ignore-unfixed",
        "--exit-code 1",
        "--ignorefile .trivyignore",
    ):
        assert flag in call


def _refs(tmp_path: Path) -> None:
    out = tmp_path / "out"
    out.mkdir(exist_ok=True)
    for name in ("central_api", "data_processor"):
        (out / f"{name}.ref").write_text(f"{GHCR}/{name}@{DIGEST}\n")
    (out / "dashboard_dist.ref").write_text(f"{GHCR}/dashboard-dist@{DIGEST}\n")


def test_release_por_tree_e_gravado_por_ultimo_e_so_uma_vez(tmp_path: Path) -> None:
    _refs(tmp_path)
    result = run_script("build.sh", fake_tools(tmp_path), "release")
    assert result.returncode == 0, result.stderr
    push = tool_calls(tmp_path, "oras")[0]
    assert push.startswith(f"push {GHCR}/release:tree-{TREE} ")
    assert "release.json:" in push
    assert "compose.yaml:" in push
    record = json.loads((tmp_path / "out/release/release.json").read_text())
    assert record["images"]["central_api"] == f"{GHCR}/central_api@{DIGEST}"


def test_release_ja_presente_nao_e_sobrescrito(tmp_path: Path) -> None:
    _refs(tmp_path)
    result = run_script("build.sh", fake_tools(tmp_path, "present"), "release")
    assert result.returncode != 0
    assert "release=already_present" in result.stderr


def test_resolve_fixa_o_release_por_digest_e_resume_os_quatro_digests(tmp_path: Path) -> None:
    env = fake_tools(tmp_path, "present") | {"CRANE_DIGEST": RELEASE_DIGEST, "RELEASE_TREE": TREE}
    (tmp_path / "release.json").write_text(json.dumps(release_record()))
    result = run_script("promote.sh", env, "resolve")
    assert result.returncode == 0, result.stderr
    out = tmp_path / "out"
    assert tool_calls(tmp_path, "crane") == [
        "auth login ghcr.io -u robot --password-stdin",
        f"digest {GHCR}/release:tree-{TREE}",
    ]
    assert tool_calls(tmp_path, "oras") == [
        f"pull {GHCR}/release@{RELEASE_DIGEST} -o {out}/release",
    ]
    assert (out / "release.ref").read_text() == f"{GHCR}/release@{RELEASE_DIGEST}\n"
    images = release_record()["images"]
    assert isinstance(images, dict)
    assert (out / "release-summary.txt").read_text().splitlines() == [
        f"release: {GHCR}/release@{RELEASE_DIGEST}",
        *(
            f"{name}: {images[name]}"
            for name in ("central_api", "data_processor", "dashboard_dist")
        ),
    ]
    assert (out / "processor.ref").read_text().strip() == f"{GHCR}/data_processor@{DIGEST}"


def test_resolve_sem_digest_do_release_falha_fechado(tmp_path: Path) -> None:
    env = fake_tools(tmp_path, "absent") | {"RELEASE_TREE": TREE}
    (tmp_path / "release.json").write_text(json.dumps(release_record()))
    result = run_script("promote.sh", env, "resolve")
    assert result.returncode != 0
    assert f"release=unresolved ref={GHCR}/release:tree-{TREE}" in result.stderr
    assert not (tmp_path / "calls").exists() or not tool_calls(tmp_path, "oras")


def test_falha_do_aws_ra_env_interrompe_o_passo_antes_do_tofu(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "present") | {"AWS_RA_FAIL": "1"}
    result = run_script("promote.sh", env, "ecr")
    assert result.returncode != 0
    assert "aws_ra_env=failed status=2" in result.stderr
    assert not tool_calls(tmp_path, "tofu")


@pytest.mark.parametrize("ecr_digest", [DIGEST, "sha256:" + "9" * 64], ids=["sucesso", "falha"])
def test_config_do_aws_ra_env_e_apagado_ao_fim_do_passo(tmp_path: Path, ecr_digest: str) -> None:
    env = promote_env(tmp_path, "present") | {"CRANE_DIGEST": ecr_digest}
    result = run_script("promote.sh", env, "ecr")
    assert (result.returncode == 0) == (ecr_digest == DIGEST), result.stderr
    created = (tmp_path / "ra-configs").read_text().split()
    assert created
    assert not [path for path in created if Path(path).exists()]


def _tag_repo(tmp_path: Path, hook_status: int) -> tuple[Path, dict[str, str]]:
    env = fake_tools(tmp_path) | {
        "GITHUB_TOKEN": "t",
        "PYTHONPATH": str(ROOT),
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    remote, work = tmp_path / "remote.git", tmp_path / "work"
    run_git(tmp_path, env, "init", "-q", "--bare", str(remote))
    hook = remote / "hooks/pre-receive"
    hook.write_text(f"#!/bin/sh\nexit {hook_status}\n")
    hook.chmod(0o755)
    run_git(tmp_path, env, "init", "-q", "-b", "main", str(work))
    (work / "f").write_text("x")
    run_git(work, env, "add", "f")
    run_git(
        work, env, "-c", "user.name=t", "-c", "user.email=t@example.test", "commit", "-q", "-m", "x"
    )
    run_git(work, env, "remote", "add", "origin", str(remote))
    (tmp_path / "out").mkdir()
    (tmp_path / "out/tree").write_text(run_git(work, env, "rev-parse", "HEAD^{tree}") + "\n")
    return work, env


def test_tag_publicada_fica_no_remoto(tmp_path: Path) -> None:
    work, env = _tag_repo(tmp_path, 0)
    result = run_script("promote.sh", env, "tag", cwd=work)
    assert result.returncode == 0, result.stderr
    remote = run_git(tmp_path, env, "--git-dir", str(tmp_path / "remote.git"), "tag", "-l")
    assert remote.startswith("prod/")
    assert remote == run_git(work, env, "tag", "-l", "prod/*")


def test_tag_recusada_no_push_e_apagada_localmente(tmp_path: Path) -> None:
    work, env = _tag_repo(tmp_path, 1)
    result = run_script("promote.sh", env, "tag", cwd=work)
    assert result.returncode != 0
    assert "prod_tag=push_failed tag=prod/" in result.stderr
    assert run_git(work, env, "tag", "-l", "prod/*") == ""


def test_ecr_copia_o_processor_com_tag_da_tree_e_confere_o_digest(tmp_path: Path) -> None:
    result = run_script("promote.sh", promote_env(tmp_path, "absent"), "ecr")
    assert result.returncode == 0, result.stderr
    assert f"copy {GHCR}/data_processor@{DIGEST} {ECR}:tree-{TREE}" in tool_calls(tmp_path, "crane")
    assert (tmp_path / "out/ecr.ref").read_text().strip() == f"{ECR}@{DIGEST}"


def test_ecr_com_tag_da_tree_em_outro_digest_e_recusado(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "present") | {"CRANE_DIGEST": "sha256:" + "9" * 64}
    result = run_script("promote.sh", env, "ecr")
    assert result.returncode != 0
    assert "ecr=digest_mismatch" in result.stderr
    assert not any(call.startswith("copy ") for call in tool_calls(tmp_path, "crane"))


@pytest.mark.parametrize(
    ("mode", "extra", "status", "error"),
    [
        ("absent", {}, 0, "Copying from"),
        ("present", {}, 0, "ecr=ready"),
        ("present", {"CRANE_DIGEST": "sha256:" + "9" * 64}, 1, "ecr=digest_mismatch"),
        (
            "denied",
            {},
            1,
            "DENIED: User: arn:aws:sts::<aws_account>:assumed-role/ci/s is not authorized",
        ),
        ("absent", {"CRANE_LOST": "1"}, 1, "UNAUTHORIZED: authentication required"),
        (
            "name_unknown",
            {},
            7,
            "NAME_UNKNOWN: The repository with name 'cnesdata-prod-processor' does not exist "
            "in the registry with id '<aws_account>'",
        ),
    ],
    ids=[
        "copia",
        "presente",
        "digest_divergente",
        "negado",
        "digest_apos_copia_falha",
        "repositorio_inexistente",
    ],
)
def test_ecr_nao_imprime_o_account_id_no_console(  # noqa: PLR0913
    tmp_path: Path, mode: str, extra: dict[str, str], status: int, error: str
) -> None:
    result = run_script("promote.sh", promote_env(tmp_path, mode) | extra, "ecr")
    assert result.returncode == status, result.stderr
    console = result.stdout + result.stderr
    assert ACCOUNT not in console
    assert "cnesdata-prod-processor" in console
    assert error in console
    if status == 0:
        assert f"ecr=ready ref=cnesdata-prod-processor@{DIGEST} state={mode}" in result.stdout
        assert (tmp_path / "out/ecr.ref").read_text().strip() == f"{ECR}@{DIGEST}"


def _plan(actions: list[str]) -> str:
    change = {
        "address": "aws_s3_bucket.x",
        "type": "aws_s3_bucket",
        "mode": "managed",
        "change": {"actions": actions},
    }
    return json.dumps({"format_version": "1.2", "resource_changes": [change]})


def test_plan_passa_copia_json_do_tfvars_e_so_o_digest_do_processor(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent")
    (tmp_path / "plan.json").write_text(_plan(["update"]))
    result = run_script("promote.sh", env, "plan")
    assert result.returncode == 0, result.stderr
    copy = f"{env['WORKSPACE_TMP']}/prod.tfvars.json"
    plan = next(call for call in tool_calls(tmp_path, "tofu") if " plan " in call)
    assert f"-var-file={copy} -var image_digest={DIGEST} -out=" in plan
    assert (tmp_path / "seen-tfvars").read_text() == TFVARS
    assert (tmp_path / "seen-mode").read_text().strip() == "600"
    assert not Path(copy).exists()
    assert "plan_change action=update address=aws_s3_bucket.x" in result.stdout


def test_plan_grava_tfplan_e_plan_json_privados_e_so_imprime_o_resumo(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent")
    (tmp_path / "plan.json").write_text(_plan(["update"]))
    result = run_script("promote.sh", env, "plan")
    assert result.returncode == 0, result.stderr
    for name in ("tfplan", "plan.json", "plan-summary.txt"):
        assert stat.S_IMODE((tmp_path / "out" / name).stat().st_mode) == 0o600, name
    assert "PLANO_COMPLETO" not in result.stdout + result.stderr
    assert "plan_guard=accepted" in result.stdout


def test_apply_imprime_so_o_resultado_sem_as_saidas(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent")
    (tmp_path / "out/tfplan").write_text("binary-plan")
    result = run_script("promote.sh", env, "apply")
    assert result.returncode == 0, result.stderr
    assert "Apply complete! Resources: 0 added, 1 changed, 0 destroyed." in result.stdout
    assert "SAIDA_SENSIVEL" not in result.stdout + result.stderr


def test_apply_que_falha_falha_o_passo(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent") | {"TOFU_APPLY_FAIL": "1"}
    (tmp_path / "out/tfplan").write_text("binary-plan")
    result = run_script("promote.sh", env, "apply")
    assert result.returncode != 0


def test_plan_que_falha_apaga_a_copia_do_tfvars(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent") | {"TOFU_PLAN_FAIL": "1"}
    result = run_script("promote.sh", env, "plan")
    assert result.returncode != 0
    copy = Path(env["WORKSPACE_TMP"], "prod.tfvars.json")
    plan = next(call for call in tool_calls(tmp_path, "tofu") if " plan " in call)
    assert f"-var-file={copy} " in plan
    assert (tmp_path / "seen-tfvars").read_text() == TFVARS
    assert not copy.exists()
    assert not [p for p in (tmp_path / "ra-configs").read_text().split() if Path(p).exists()]


def test_plan_sem_workspace_tmp_falha_fechado(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent")
    del env["WORKSPACE_TMP"]
    result = run_script("promote.sh", env, "plan")
    assert result.returncode != 0
    assert "env_missing name=WORKSPACE_TMP" in result.stderr


def test_plan_sem_o_var_file_falha_fechado(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent") | {"PROD_TFVARS": str(tmp_path / "ausente.json")}
    result = run_script("promote.sh", env, "plan")
    assert result.returncode != 0
    assert "prod_tfvars=missing" in result.stderr
    assert not (tmp_path / "calls").exists() or not tool_calls(tmp_path, "tofu")


def test_plan_recusado_pela_guarda_falha_o_passo(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent")
    (tmp_path / "plan.json").write_text(_plan(["delete"]))
    result = run_script("promote.sh", env, "plan")
    assert result.returncode != 0
    assert "plan_guard=refused address=aws_s3_bucket.x reason=delete" in result.stdout


def test_resolve_do_dumpagent_valida_a_tag_antes_do_git(tmp_path: Path) -> None:
    env = fake_tools(tmp_path) | {"TAG": "prod/2026-12-15.1"}
    git = tmp_path / "bin/git"
    git.write_text(FAKE)
    git.chmod(0o755)
    result = run_script("dumpagent.sh", env, "resolve")
    assert result.returncode != 0
    assert "version_invalid" in result.stderr
    assert not (tmp_path / "calls").exists() or not tool_calls(tmp_path, "git")


def test_canal_do_dumpagent_nao_roda_em_dry_run(tmp_path: Path) -> None:
    env = fake_tools(tmp_path) | {"TAG": "dumpagent-go-v0.1.3", "DRY_RUN": "true"}
    result = run_script("dumpagent.sh", env, "r2-channel")
    assert result.returncode != 0
    assert "channel=dry_run" in result.stderr
