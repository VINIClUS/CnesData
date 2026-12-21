"""Jenkinsfiles finos: credenciais por pasta, aprovação, lock e ordem de publicação."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

from scripts.check_no_infra_coupling import PATTERN as COUPLING
from tests.deploy._ci_fakes import GHCR_STEPS

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / "Jenkinsfile"
PROMOTE = ROOT / "Jenkinsfile.promote"
DUMPAGENT = ROOT / "Jenkinsfile.dumpagent"
SCRIPTS = sorted((ROOT / "deploy/ci").glob("*.sh"))
_CREDENTIAL = re.compile(r"credentials(?:Id)?: \[?'([a-z0-9-]+)'")
FORBIDDEN = re.compile(rf"{COUPLING.pattern}|host gate", re.IGNORECASE)
NEW_FILES = (
    BUILD,
    PROMOTE,
    DUMPAGENT,
    *SCRIPTS,
    *(ROOT / "deploy").glob("*.py"),
    *(ROOT / "deploy/dashboard").glob("*.py"),
    *(ROOT / "deploy/dumpagent").glob("*.py"),
    ROOT / "deploy/api/compose.yaml",
    ROOT / "deploy/release.schema.json",
    ROOT / "docs/runbooks/release.md",
)


SLOT = "lock('vps-ci-slot') {"
PRODUCTION = "lock(resource: 'cnesdata-production')"
_SH_CALL = re.compile(r"(?<![\w.])sh[ (]")
CACHES = ("GOMODCACHE", "GOCACHE", "GOLANGCI_LINT_CACHE", "UV_CACHE_DIR", "TRIVY_CACHE_DIR")
_HOME_SCRIPT = re.compile(r"return '''(.*?)''' \+ script", re.DOTALL)
DOCKER_CONFIG = 'DOCKER_CONFIG = "${WORKSPACE}@tmp/docker-config"'
CLEANUP = "script { runSh('rm -rf \"$DOCKER_CONFIG\"') }"


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _block(text: str, start: int) -> str:
    opening = text.index("{", start)
    depth = 0
    for index in range(opening, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[opening : index + 1]
    raise AssertionError(f"block=unclosed start={start}")


def _slots(text: str) -> list[str]:
    return [_block(text, match.start()) for match in re.finditer(re.escape(SLOT), text)]


def _spans(text: str, marker: str) -> list[tuple[int, int]]:
    spans = []
    for match in re.finditer(re.escape(marker), text):
        start = text.index("{", match.start())
        spans.append((start, start + len(_block(text, match.start()))))
    return spans


def _home_script(path: Path) -> str:
    found = _HOME_SCRIPT.search(_text(path))
    assert found is not None
    return found.group(1)


def _run_home(path: Path, env: dict[str, str], tail: str) -> subprocess.CompletedProcess[str]:
    shell = shutil.which("sh")
    assert shell is not None
    return subprocess.run(  # noqa: S603 -- Runs the Jenkinsfile prefix under sh -xe.
        [shell, "-xe", "-c", _home_script(path) + tail],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def _credentials(path: Path) -> set[str]:
    return set(_CREDENTIAL.findall(_text(path)))


def test_build_so_enxerga_o_push_do_ghcr() -> None:
    assert _credentials(BUILD) == {"ghcr-push"}
    text = _text(BUILD)
    assert "label 'linux-build'" in text
    assert "disableConcurrentBuilds()" in text
    assert "input " not in text


def test_promote_usa_so_credenciais_da_pasta_prod() -> None:
    assert _credentials(PROMOTE) == {
        "aws-ra-certificate",
        "aws-ra-private-key",
        "ghcr-push",
        "cosign-key",
        "cosign-password",
        "deploy-ssh",
        "deploy-known-hosts",
        "github-cnesdata-contents",
        "prod-tfvars",
    }


def _bindings(text: str, position: int) -> str:
    headers = []
    for match in re.finditer(re.escape("withCredentials("), text):
        opening = text.index("{", match.start())
        if opening < position < opening + len(_block(text, match.start())):
            headers.append(text[match.start() : opening])
    return "".join(headers)


def _stage(text: str, position: int) -> str:
    for match in re.finditer(r"stage\('[A-Za-z]+'\)", text):
        start = text.index("{", match.start())
        body = _block(text, match.start())
        if start < position < start + len(body):
            return body
    raise AssertionError(f"stage=missing position={position}")


def test_antes_do_input_so_o_resolve_le_o_ghcr_e_o_plan_le_aws_e_tfvars() -> None:
    text = _text(PROMOTE)
    approval = text.index("input message:")
    for credential in ("cosign-key", "deploy-ssh", "github-cnesdata-contents"):
        assert text.index(f"'{credential}'") > approval, credential
    assert text[text.index("pipeline {") : approval].count("ghcrPush()") == 1
    assert "ghcrPush()" in _bindings(text, text.index("promote('resolve')"))
    assert "ghcrPush()" not in _bindings(text, text.index("promote('plan')"))
    assert text.count("'prod-tfvars'") == 1
    assert text.index("'prod-tfvars'") < text.index("promote('plan')") < approval
    assert "submitter: 'vinicius,claude-operator'" in text


def test_ghcr_push_entrega_usuario_e_token_do_login_do_promote() -> None:
    text = _text(PROMOTE)
    helper = _block(text, text.index("def ghcrPush()"))
    assert text.count("'ghcr-push'") == 1
    for fragment in (
        "usernamePassword(credentialsId: 'ghcr-push'",
        "usernameVariable: 'GHCR_USER'",
        "passwordVariable: 'GHCR_TOKEN'",
    ):
        assert fragment in helper, fragment


def test_passos_que_logam_no_ghcr_no_script_sao_os_ligados_ao_ghcr_push() -> None:
    script = _text(ROOT / "deploy/ci/promote.sh")
    bodies = re.findall(r"^cmd_([a-z_]+)\(\) \{$(.*?)^\}$", script, re.MULTILINE | re.DOTALL)
    logged = {name.replace("_", "-") for name, body in bodies if "ghcr_login" in body}
    assert logged == set(GHCR_STEPS)


@pytest.mark.parametrize("step", GHCR_STEPS)
def test_passo_do_ghcr_liga_ghcr_push_e_docker_config_apagado_no_post(step: str) -> None:
    text = _text(PROMOTE)
    call = f"promote('{step}')"
    assert text.count(call) == 1
    position = text.index(call)
    assert "ghcrPush()" in _bindings(text, position)
    stage = _stage(text, position)
    environment = _block(stage, stage.index("environment {"))
    assert DOCKER_CONFIG in environment
    always = _block(stage, stage.index("always {", stage.index("post {")))
    assert CLEANUP in always


def test_promote_trava_o_recurso_de_producao_com_milestone_e_executor_livre_no_input() -> None:
    text = _text(PROMOTE)
    assert "agent none" in text
    assert "lock(resource: 'cnesdata-production')" in text
    assert "milestone(" in text
    assert "string(name: 'RELEASE_TREE', defaultValue: ''" in text
    assert "booleanParam(name: 'ALLOW_IAM_CHANGES', defaultValue: false" in text
    approve = text[text.index("stage('Approve')") : text.index("stage('Promote')")]
    assert "agent" not in approve
    assert "timeout(" in approve


def _promote_steps() -> str:
    text = _text(PROMOTE)
    return text[text.index("stage('Promote')") :]


def test_promote_restaura_o_dashboard_em_qualquer_falha_do_apply_em_diante() -> None:
    steps = _promote_steps()
    assert "returnStatus" not in steps
    assert steps.count("try {") == 1
    assert steps.count("} catch (err) {") == 1
    assert steps.count("promote('rollback-dashboard')") == 1
    order = [
        "promote('ecr')",
        "try {",
        "promote('apply')",
        "promote('dashboard')",
        "promote('bundle')",
        "promote('sign')",
        "promote('deploy')",
        "promote('smoke-api')",
        "promote('smoke-release')",
        "} catch (err) {",
        "promote('rollback-dashboard')",
        "throw err",
        "promote('tag')",
    ]
    positions = [steps.index(step) for step in order]
    assert positions == sorted(positions)


def test_promote_tenta_os_dois_rollbacks_e_termina_com_falha() -> None:
    steps = _promote_steps()
    handler = steps[steps.index("} catch (err) {") : steps.index("throw err")]
    assert handler.count("catchError(buildResult: 'FAILURE', stageResult: 'FAILURE')") == 2
    api = handler.index("promote('rollback-api')")
    dashboard = handler.index("promote('rollback-dashboard')")
    assert handler.index("if (deployed)") < api < dashboard
    assert handler.rindex("catchError(", 0, dashboard) > api
    assert "'deploy-ssh'" in handler[:api]
    deploy = steps.index("promote('deploy')")
    assert deploy < steps.index("deployed = true") < steps.index("promote('smoke-api')")


def test_promote_nao_guarda_nem_arquiva_o_plano_completo() -> None:
    text = _text(PROMOTE)
    assert "stash name: 'promotion', includes: 'out/**', excludes: 'out/plan.json'" in text
    archive = re.findall(r"archiveArtifacts\(\s+artifacts: '([^']+)',\s+excludes: '([^']+)'", text)
    assert archive == [
        (
            "out/plan-summary.txt, out/release/*, out/bundle/*, out/*.ref",
            "out/bundle/config.json, out/ecr.ref",
        )
    ]
    assert "tfplan" not in text


def test_promote_nao_arquiva_o_ecr_ref_com_o_host_do_ecr() -> None:
    text = _text(PROMOTE)
    archive = re.search(r"archiveArtifacts\(\s+artifacts: '([^']+)',\s+excludes: '([^']+)'", text)
    assert archive is not None
    assert "out/*.ref" in archive.group(1).split(", ")
    assert "out/ecr.ref" in archive.group(2).split(", ")


def test_input_mostra_os_digests_do_release_e_das_tres_imagens() -> None:
    text = _text(PROMOTE)
    assert "env.RELEASE_SUMMARY = readFile('out/release-summary.txt')" in text
    message = text[text.index("input message:") : text.index("ok: 'Promover'")]
    assert "${env.RELEASE_SUMMARY}" in message
    assert "PROCESSOR_REF" not in text


def test_build_roda_no_agente_de_build_e_promote_e_dumpagent_no_de_prod() -> None:
    assert re.findall(r"label '([a-z-]+)'", _text(BUILD)) == ["linux-build"]
    assert re.findall(r"label '([a-z-]+)'", _text(PROMOTE)) == ["linux-prod", "linux-prod"]
    assert re.findall(r"label '([a-z-]+)'", _text(DUMPAGENT)) == ["linux-prod"]


@pytest.mark.parametrize(
    ("path", "heavy", "light"),
    [
        (
            BUILD,
            [
                "build.sh image central_api",
                "build.sh image data_processor",
                "build.sh dist",
                "build.sh scan",
            ],
            ["build.sh login", "build.sh state", "build.sh release"],
        ),
        (
            DUMPAGENT,
            ["dumpagent.sh gate", "dumpagent.sh build"],
            [
                "dumpagent.sh resolve",
                "dumpagent.sh preflight",
                "dumpagent.sh github",
                "dumpagent.sh r2",
                "dumpagent.sh cleanup",
            ],
        ),
    ],
    ids=["build", "dumpagent"],
)
def test_stages_pesados_rodam_no_slot_e_os_leves_fora(
    path: Path, heavy: list[str], light: list[str]
) -> None:
    text = _text(path)
    slots = "".join(_slots(text))
    for step in heavy:
        assert text.count(step) == slots.count(step) > 0, step
    for step in light:
        assert step in text
        assert step not in slots, step
    assert "cnesdata-production" not in text


def test_promote_usa_um_slot_no_plan_e_outro_do_apply_ao_smoke() -> None:
    text = _text(PROMOTE)
    plan, promotion = _slots(text)
    assert "promote('plan')" in plan
    assert "promote('resolve')" not in plan
    for step in (
        "apply",
        "dashboard",
        "bundle",
        "sign",
        "deploy",
        "smoke-api",
        "smoke-release",
        "rollback-api",
        "rollback-dashboard",
    ):
        assert f"promote('{step}')" in promotion, step
    for step in ("resolve", "ecr", "tag"):
        assert f"promote('{step}')" not in promotion, step


def test_input_do_promote_fica_fora_do_slot() -> None:
    text = _text(PROMOTE)
    approve = text[text.index("stage('Approve')") : text.index("stage('Promote')")]
    assert "lock(" not in approve
    assert all("input " not in slot for slot in _slots(text))


def test_promote_trava_producao_por_fora_e_o_slot_por_dentro() -> None:
    text = _text(PROMOTE)
    promote = text[text.index("stage('Promote')") :]
    production = promote.index(PRODUCTION)
    slot = promote.index(SLOT)
    assert production < slot
    assert slot < promote.index("promote('apply')")
    assert promote.count(PRODUCTION) == text.count(PRODUCTION) == 1
    assert all("cnesdata-production" not in body for body in _slots(text))
    plan = text[text.index("stage('Plan')") : text.index("stage('Approve')")]
    assert "cnesdata-production" not in plan


@pytest.mark.parametrize("path", [BUILD, PROMOTE, DUMPAGENT], ids=lambda path: path.name)
def test_todo_step_sh_passa_pelo_prefixo_do_home(path: Path) -> None:
    text = _text(path)
    pipeline = text.index("pipeline {")
    calls = [match.start() for match in _SH_CALL.finditer(text)]
    assert calls
    assert all(call < pipeline for call in calls)
    for call in calls:
        assert "homeScript(script)" in text[call : text.index("\n", call)]
    assert _home_script(path) == _home_script(BUILD)


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignora diretório read-only")
@pytest.mark.parametrize("path", [BUILD, PROMOTE, DUMPAGENT], ids=lambda path: path.name)
def test_home_com_modcache_read_only_e_recriado_vazio(path: Path, tmp_path: Path) -> None:
    workspace_tmp = tmp_path / "job@tmp"
    module = workspace_tmp / "home/go/pkg/mod/golang.org/x/sync@v0.10.0"
    module.mkdir(parents=True)
    (module / "README.md").write_text("x")
    module.chmod(0o555)
    env = {"PATH": os.environ["PATH"], "WORKSPACE_TMP": str(workspace_tmp)}
    result = _run_home(path, env, 'ls -A "$HOME"\n')
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


def test_home_sem_workspace_tmp_falha_antes_de_apagar(tmp_path: Path) -> None:
    result = _run_home(BUILD, {"PATH": os.environ["PATH"], "HOME": str(tmp_path)}, "true\n")
    assert result.returncode != 0
    assert "rm -rf" not in result.stderr
    assert tmp_path.exists()


@pytest.mark.parametrize("path", [BUILD, PROMOTE, DUMPAGENT], ids=lambda path: path.name)
def test_caches_ficam_fora_do_home_e_o_agente_pode_defini_los(path: Path, tmp_path: Path) -> None:
    workspace_tmp = tmp_path / "job@tmp"
    base = {"PATH": os.environ["PATH"], "WORKSPACE_TMP": str(workspace_tmp)}
    names = {
        "GOMODCACHE": "go-mod",
        "GOCACHE": "go-build",
        "GOLANGCI_LINT_CACHE": "golangci-lint",
        "UV_CACHE_DIR": "uv",
        "TRIVY_CACHE_DIR": "trivy",
    }
    for env, expected in (
        (base, {name: f"{tmp_path}/{leaf}" for name, leaf in names.items()}),
        (
            base | {"GOMODCACHE": "/agente/go-mod"},
            {name: f"{tmp_path}/{leaf}" for name, leaf in names.items()}
            | {"GOMODCACHE": "/agente/go-mod"},
        ),
    ):
        result = _run_home(path, env, "env\n")
        assert result.returncode == 0, result.stderr
        exported = dict(line.split("=", 1) for line in result.stdout.splitlines())
        assert {name: exported.get(name) for name in CACHES} == expected
        assert not any(value.startswith(exported["HOME"]) for value in expected.values())


def test_timeouts_do_promote_nao_contam_espera_de_executor_nem_de_slot() -> None:
    text = _text(PROMOTE)
    for stage in ("Plan", "Promote"):
        body = _block(text, text.index(f"stage('{stage}')"))
        assert "timeout(" not in body[: body.index("steps {")], stage
        timeouts = _spans(body, "timeout(")
        for call in re.finditer(r"promote\('[a-z-]+'\)", body):
            assert any(start < call.start() < end for start, end in timeouts), call.group()
    plan, promotion = _slots(text)
    assert plan.index("timeout(") < plan.index("promote('plan')")
    work = _block(promotion, promotion.index("timeout("))
    assert "promote('apply')" in work
    assert "promote('smoke-release')" in work
    assert "rollback" not in work
    assert promotion.index("timeout(") > promotion.index("try {")


def test_dumpagent_publica_draft_r2_undraft_e_canal_por_ultimo() -> None:
    text = _text(DUMPAGENT)
    assert _credentials(DUMPAGENT) == {"github-cnesdata-contents", "releases-r2"}
    stages = re.findall(r"stage\('([^']+)'\)", text)
    assert stages == [
        "Resolve",
        "Preflight R2",
        "Gate Go",
        "Build",
        "GitHub draft",
        "R2 objects",
        "GitHub undraft",
        "R2 channel",
    ]
    channel = text[text.index("stage('R2 channel')") : text.index("post {")]
    assert "dumpagent.sh r2-channel" in channel
    assert "!params.DRY_RUN" in channel
    assert "string(name: 'TAG'" in text
    assert "booleanParam(name: 'DRY_RUN'" in text


@pytest.mark.parametrize("path", SCRIPTS, ids=lambda path: path.name)
def test_scripts_sao_executaveis_estritos_e_sem_xtrace(path: Path) -> None:
    text = _text(path)
    assert path.stat().st_mode & stat.S_IXUSR
    assert "set -euo pipefail" in text
    assert "set -x" not in text
    assert "xtrace" not in text.replace("Never enable xtrace", "")


@pytest.mark.parametrize("path", NEW_FILES, ids=lambda path: str(path.relative_to(ROOT)))
def test_arquivos_novos_nao_conhecem_a_infra(path: Path) -> None:
    assert FORBIDDEN.search(_text(path)) is None
