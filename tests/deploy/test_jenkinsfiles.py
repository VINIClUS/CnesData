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


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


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
    archive = re.findall(r"archiveArtifacts artifacts: '([^']+)',\s+excludes: '([^']+)'", text)
    assert archive == [("out/plan-summary.txt, out/release/*, out/bundle/*, out/*.ref",
                        "out/bundle/config.json")]
    assert "tfplan" not in text


def test_input_mostra_os_digests_do_release_e_das_tres_imagens() -> None:
    text = _text(PROMOTE)
    assert "env.RELEASE_SUMMARY = readFile('out/release-summary.txt')" in text
    message = text[text.index("input message:"):text.index("ok: 'Promover'")]
    assert "${env.RELEASE_SUMMARY}" in message
    assert "PROCESSOR_REF" not in text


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
