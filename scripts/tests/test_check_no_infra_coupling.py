"""Testes do scanner de acoplamento com a infra externa do CD."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts.check_no_infra_coupling import Finding, main, scan

CI_WORKFLOW = Path(__file__).resolve().parents[2] / ".github/workflows/ci.yml"


def _write(root: Path, rel: str, text: str) -> str:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")
    return rel


def _matches(root: Path, rel: str, text: str) -> list[str]:
    _write(root, rel, text)
    return [finding.match for finding in scan(root, [rel])]


def _git(root: Path, *args: str) -> None:
    git = shutil.which("git")
    assert git is not None
    subprocess.run([git, "-C", str(root), *args], check=True)


def _git_repo(root: Path) -> None:
    _git(root, "init", "-q")


@pytest.mark.parametrize(
    "term",
    [
        "infra-ansible",
        "Infra-Ansible",
        "cnesdata-delivery",
        "CNESDATA_DELIVERY",
        "personal-platform",
        "Personal Platform",
        "personal_platform",
        "host_gate",
        "HOST_GATE",
        "INFRA_ANSIBLE_REPO",
        "cnesdata_ia_checkout",
        "ia_tree",
        "IA_TREE",
    ],
)
def test_rejeita_cada_termo_proibido_sem_diferenciar_caixa(tmp_path: Path, term: str) -> None:
    assert _matches(tmp_path, "docs/runbooks/x.md", f"ver {term} aqui\n") == [term]


@pytest.mark.parametrize(
    "text",
    [
        "host gate\n",
        "infra ansible\n",
        "cnesdata-landing\n",
        "ia-tree\n",
        "personal\nplatform\n",
    ],
)
def test_aceita_texto_que_nao_casa_o_padrao(tmp_path: Path, text: str) -> None:
    assert _matches(tmp_path, "docs/runbooks/x.md", text) == []


def test_reporta_cada_ocorrencia_com_path_e_linha(tmp_path: Path) -> None:
    rel = _write(tmp_path, "deploy/ci/x.sh", "a infra-ansible\nb\nc host_gate ia_tree\n")

    assert scan(tmp_path, [rel]) == [
        Finding(rel, 1, "infra-ansible"),
        Finding(rel, 3, "host_gate"),
        Finding(rel, 3, "ia_tree"),
    ]


@pytest.mark.parametrize(
    "rel",
    [
        "docs/superpowers/specs/x.md",
        "docs/superpowers/plans/sub/y.md",
        "docs/project-context.md",
        "scripts/check_no_infra_coupling.py",
        "scripts/tests/test_check_no_infra_coupling.py",
    ],
)
def test_allowlist_libera_historico_e_o_proprio_scanner(tmp_path: Path, rel: str) -> None:
    assert _matches(tmp_path, rel, "infra-ansible host_gate\n") == []


@pytest.mark.parametrize(
    "rel",
    [
        "docs/superpowers.md",
        "docs/project-context-2.md",
        "docs/runbooks/project-context.md",
        "scripts/check_no_infra_coupling_v2.py",
        "tests/scripts/test_check_no_infra_coupling.py",
    ],
)
def test_allowlist_nao_cobre_paths_vizinhos(tmp_path: Path, rel: str) -> None:
    assert _matches(tmp_path, rel, "infra-ansible\n") == ["infra-ansible"]


def test_ignora_arquivo_binario(tmp_path: Path) -> None:
    target = tmp_path / "docs/fixtures/x.zip"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"\xff\xfe infra-ansible \x00")

    assert scan(tmp_path, ["docs/fixtures/x.zip"]) == []


def test_ignora_path_ausente_no_disco(tmp_path: Path) -> None:
    assert scan(tmp_path, ["docs/removido.md"]) == []


def test_main_sai_1_para_arquivo_rastreado_e_novo_com_uma_linha_por_ocorrencia(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _git_repo(tmp_path)
    _git(tmp_path, "add", _write(tmp_path, "docs/a.md", "x\nver cnesdata-delivery\n"))
    _write(tmp_path, "infra/b.tf", "# INFRA_ANSIBLE_REPO\n")

    assert main(["--root", str(tmp_path)]) == 1

    assert capsys.readouterr().out.splitlines() == [
        "infra_coupling location=docs/a.md:2 match=cnesdata-delivery",
        "infra_coupling location=infra/b.tf:1 match=INFRA_ANSIBLE_REPO",
        "infra_coupling_findings=2 files=2",
    ]


def test_main_sai_0_sem_achados(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _git_repo(tmp_path)
    _write(tmp_path, "docs/a.md", "deploy pelo Jenkins\n")
    _write(tmp_path, "docs/superpowers/specs/x.md", "infra-ansible\n")

    assert main(["--root", str(tmp_path)]) == 0
    assert capsys.readouterr().out == "infra_coupling_findings=0 files=0\n"


def test_main_ignora_arquivo_do_gitignore(tmp_path: Path) -> None:
    _git_repo(tmp_path)
    _write(tmp_path, ".gitignore", "local/\n")
    _write(tmp_path, "local/notas.md", "infra-ansible\n")

    assert main(["--root", str(tmp_path)]) == 0


def test_main_encontra_path_com_acento(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _git_repo(tmp_path)
    _write(tmp_path, "docs/operação.md", "host_gate\n")

    assert main(["--root", str(tmp_path)]) == 1
    assert "location=docs/operação.md:1 match=host_gate" in capsys.readouterr().out


def test_main_recusa_root_inexistente(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        main(["--root", str(tmp_path / "ausente")])


def test_ci_roda_o_check_em_todo_pr_e_push_sem_filtro_de_paths() -> None:
    workflow = yaml.safe_load(CI_WORKFLOW.read_text(encoding="utf-8"))
    triggers = workflow[True]
    steps = workflow["jobs"]["lint-test-coverage"]["steps"]

    for event in ("pull_request", "push"):
        assert {"paths", "paths-ignore"}.isdisjoint(triggers[event]), event
    assert any("scripts/check_no_infra_coupling.py" in step.get("run", "") for step in steps)
