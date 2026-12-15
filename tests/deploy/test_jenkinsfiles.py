"""Jenkinsfiles finos: credenciais por pasta, aprovação, lock e ordem de publicação."""

from __future__ import annotations

import re
import stat
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / "Jenkinsfile"
PROMOTE = ROOT / "Jenkinsfile.promote"
DUMPAGENT = ROOT / "Jenkinsfile.dumpagent"
SCRIPTS = sorted((ROOT / "deploy/ci").glob("*.sh"))
_CREDENTIAL = re.compile(r"credentials(?:Id)?: \[?'([a-z0-9-]+)'")
FORBIDDEN = re.compile(
    r"infra-ansible|cnesdata-delivery|cnesdata_delivery|personal.platform|host_gate|host gate",
    re.IGNORECASE,
)
NEW_FILES = (
    BUILD, PROMOTE, DUMPAGENT, *SCRIPTS,
    *(ROOT / "deploy").glob("*.py"), *(ROOT / "deploy/dashboard").glob("*.py"),
    *(ROOT / "deploy/dumpagent").glob("*.py"), ROOT / "deploy/api/compose.yaml",
    ROOT / "deploy/release.schema.json", ROOT / "docs/runbooks/release.md",
)


SLOT = "lock('vps-ci-slot') {"
PRODUCTION = "lock(resource: 'cnesdata-production')"
_SH_CALL = re.compile(r"(?<![\w.])sh[ (]")
EPHEMERAL_HOME = 'export HOME="${WORKSPACE_TMP:?}/home"\\nrm -rf "$HOME"\\nmkdir -p "$HOME"\\n'


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _block(text: str, start: int) -> str:
    opening = text.index("{", start)
    depth = 0
    for index in range(opening, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[opening:index + 1]
    raise AssertionError(f"block=unclosed start={start}")


def _slots(text: str) -> list[str]:
    return [_block(text, match.start()) for match in re.finditer(re.escape(SLOT), text)]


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
        "aws-ra-certificate", "aws-ra-private-key", "ghcr-push", "cosign-key",
        "cosign-password", "deploy-ssh", "deploy-known-hosts", "github-cnesdata-contents",
        "prod-tfvars",
    }


def test_promote_so_libera_credencial_fora_da_leitura_aws_depois_do_input() -> None:
    text = _text(PROMOTE)
    approval = text.index("input message:")
    for credential in ("ghcr-push", "cosign-key", "deploy-ssh", "github-cnesdata-contents"):
        assert text.index(f"'{credential}'") > approval, credential
    assert text.count("'prod-tfvars'") == 1
    assert text.index("'prod-tfvars'") < text.index("promote('plan')") < approval
    assert "submitter: 'vinicius,claude-operator'" in text


def test_promote_trava_o_recurso_de_producao_com_milestone_e_executor_livre_no_input() -> None:
    text = _text(PROMOTE)
    assert "agent none" in text
    assert "lock(resource: 'cnesdata-production')" in text
    assert "milestone(" in text
    assert "string(name: 'RELEASE_TREE', defaultValue: ''" in text
    assert "booleanParam(name: 'ALLOW_IAM_CHANGES', defaultValue: false" in text
    approve = text[text.index("stage('Approve')"):text.index("stage('Promote')")]
    assert "agent" not in approve
    assert "timeout(" in approve


def _promote_steps() -> str:
    text = _text(PROMOTE)
    return text[text.index("stage('Promote')"):]


def test_promote_restaura_o_dashboard_em_qualquer_falha_do_apply_em_diante() -> None:
    steps = _promote_steps()
    assert "returnStatus" not in steps
    assert steps.count("try {") == 1
    assert steps.count("} catch (err) {") == 1
    assert steps.count("promote('rollback-dashboard')") == 1
    order = ["promote('ecr')", "try {", "promote('apply')", "promote('dashboard')",
             "promote('bundle')", "promote('sign')", "promote('deploy')", "promote('smoke-api')",
             "promote('smoke-release')", "} catch (err) {", "promote('rollback-dashboard')",
             "throw err", "promote('tag')"]
    positions = [steps.index(step) for step in order]
    assert positions == sorted(positions)


def test_promote_tenta_os_dois_rollbacks_e_termina_com_falha() -> None:
    steps = _promote_steps()
    handler = steps[steps.index("} catch (err) {"):steps.index("throw err")]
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
    assert archive == [("out/plan-summary.txt, out/release/*, out/bundle/*, out/*.ref",
                        "out/bundle/config.json")]
    assert "tfplan" not in text


def test_input_mostra_os_digests_do_release_e_das_tres_imagens() -> None:
    text = _text(PROMOTE)
    assert "env.RELEASE_SUMMARY = readFile('out/release-summary.txt')" in text
    message = text[text.index("input message:"):text.index("ok: 'Promover'")]
    assert "${env.RELEASE_SUMMARY}" in message
    assert "PROCESSOR_REF" not in text


def test_build_roda_no_agente_de_build_e_promote_e_dumpagent_no_de_prod() -> None:
    assert re.findall(r"label '([a-z-]+)'", _text(BUILD)) == ["linux-build"]
    assert re.findall(r"label '([a-z-]+)'", _text(PROMOTE)) == ["linux-prod", "linux-prod"]
    assert re.findall(r"label '([a-z-]+)'", _text(DUMPAGENT)) == ["linux-prod"]


@pytest.mark.parametrize(
    ("path", "heavy", "light"),
    [
        (BUILD, ["build.sh image central_api", "build.sh image data_processor",
                 "build.sh dist", "build.sh scan"],
         ["build.sh login", "build.sh state", "build.sh release"]),
        (DUMPAGENT, ["dumpagent.sh gate", "dumpagent.sh build"],
         ["dumpagent.sh resolve", "dumpagent.sh preflight", "dumpagent.sh github",
          "dumpagent.sh r2", "dumpagent.sh cleanup"]),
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
    for step in ("apply", "dashboard", "bundle", "sign", "deploy", "smoke-api",
                 "smoke-release", "rollback-api", "rollback-dashboard"):
        assert f"promote('{step}')" in promotion, step
    for step in ("resolve", "ecr", "tag"):
        assert f"promote('{step}')" not in promotion, step


def test_input_do_promote_fica_fora_do_slot() -> None:
    text = _text(PROMOTE)
    approve = text[text.index("stage('Approve')"):text.index("stage('Promote')")]
    assert "lock(" not in approve
    assert all("input " not in slot for slot in _slots(text))


def test_promote_trava_producao_por_fora_e_o_slot_por_dentro() -> None:
    text = _text(PROMOTE)
    promote = text[text.index("stage('Promote')"):]
    production = promote.index(PRODUCTION)
    slot = promote.index(SLOT)
    assert production < slot
    assert slot < promote.index("promote('apply')")
    assert promote.count(PRODUCTION) == text.count(PRODUCTION) == 1
    assert all("cnesdata-production" not in body for body in _slots(text))
    plan = text[text.index("stage('Plan')"):text.index("stage('Approve')")]
    assert "cnesdata-production" not in plan


@pytest.mark.parametrize("path", [BUILD, PROMOTE, DUMPAGENT], ids=lambda path: path.name)
def test_todo_step_sh_roda_com_home_efemero_vazio(path: Path) -> None:
    text = _text(path)
    pipeline = text.index("pipeline {")
    calls = [match.start() for match in _SH_CALL.finditer(text)]
    assert calls
    assert all(call < pipeline for call in calls)
    assert f"return '{EPHEMERAL_HOME}' + script" in text
    for call in calls:
        assert "homeScript(script)" in text[call:text.index("\n", call)]


def test_dumpagent_publica_draft_r2_undraft_e_canal_por_ultimo() -> None:
    text = _text(DUMPAGENT)
    assert _credentials(DUMPAGENT) == {"github-cnesdata-contents", "releases-r2"}
    stages = re.findall(r"stage\('([^']+)'\)", text)
    assert stages == ["Resolve", "Preflight R2", "Gate Go", "Build", "GitHub draft",
                      "R2 objects", "GitHub undraft", "R2 channel"]
    channel = text[text.index("stage('R2 channel')"):text.index("post {")]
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
