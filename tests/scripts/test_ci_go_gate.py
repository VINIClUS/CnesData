"""Gate Go de PR: detecção de mudança fail-closed, comandos do gate e ligação no ci.yml."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/ci_go_gate.sh"
BASH = shutil.which("bash") or "/bin/bash"
GIT = shutil.which("git") or "/usr/bin/git"
ZERO_SHA = "0" * 40
AGENT_FILE = "apps/dump_agent_go/main.go"

GO_FAKE = """#!/usr/bin/env bash
printf 'go GOOS=%s %s\\n' "${GOOS-unset}" "$*" >> "$CALLS"
"""

LINT_FAKE = """#!/usr/bin/env bash
printf 'golangci-lint GOOS=%s %s\\n' "${GOOS-unset}" "$*" >> "$CALLS"
[ "$1" != version ] || echo "golangci-lint has version v${LINT_VERSION} built with go1.26"
"""

GIT_FAKE = """#!/usr/bin/env bash
printf 'git %s\\n' "$*" >> "$CALLS"
"""


def _git(repo: Path, *args: str) -> str:
    identity = ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
    result = subprocess.run(  # noqa: S603
        [GIT, *identity, *args], cwd=repo, check=True, capture_output=True, text=True
    )
    return result.stdout.strip()


def _commit(repo: Path, path: str, content: str) -> str:
    target = repo / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", path)
    return _git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    origin = tmp_path / "origin"
    (origin / "scripts").mkdir(parents=True)
    _git(origin, "init", "-q")
    shutil.copy(SCRIPT, origin / "scripts/ci_go_gate.sh")
    _commit(origin, AGENT_FILE, "package main\n")
    _git(origin, "remote", "add", "origin", str(origin))
    return origin


def _changed(repo: Path, base: str) -> str:
    result = subprocess.run(  # noqa: S603
        [BASH, "scripts/ci_go_gate.sh", "changed"],
        cwd=repo,
        env=os.environ | {"BASE_SHA": base},
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


@pytest.mark.parametrize(
    "path",
    [
        AGENT_FILE,
        "docs/contracts/openapi.json",
        "apps/data_processor/tests/fixtures/sia/edge_golden/x.parquet",
        "tests/fixtures/delta_roundtrip/x.parquet",
        "docs/fixtures/data-plane/raw-manifest-v1.json",
        "docs/runbooks/dumpagent-install-windows.md",
        ".github/workflows/ci.yml",
        "scripts/ci_go_gate.sh",
    ],
)
def test_mudanca_em_fonte_do_gate_roda_os_passos_go(repo: Path, path: str) -> None:
    base = _git(repo, "rev-parse", "HEAD")
    _commit(repo, path, (repo / path).read_text() + "\n# x\n" if (repo / path).exists() else "x\n")
    assert _changed(repo, base) == "run=true"


def test_mudanca_so_fora_do_agente_pula_os_passos_go(repo: Path) -> None:
    base = _git(repo, "rev-parse", "HEAD")
    _commit(repo, "packages/x.py", "x = 1\n")
    assert _changed(repo, base) == "run=false"


def test_arquivo_movido_para_fora_do_agente_roda_os_passos_go(repo: Path) -> None:
    base = _git(repo, "rev-parse", "HEAD")
    (repo / "other").mkdir()
    _git(repo, "mv", AGENT_FILE, "other/main.go")
    _git(repo, "commit", "-qm", "move")
    assert _changed(repo, base) == "run=true"


@pytest.mark.parametrize("base", ["", ZERO_SHA, "f" * 40], ids=["vazia", "zeros", "inexistente"])
def test_base_sem_diff_calculavel_roda_os_passos_go(repo: Path, base: str) -> None:
    assert _changed(repo, base) == "run=true"


def test_base_ja_presente_nao_encurta_o_historico_do_clone(repo: Path) -> None:
    base = _git(repo, "rev-parse", "HEAD")
    _commit(repo, "packages/x.py", "x = 1\n")
    _changed(repo, base)
    assert _git(repo, "rev-parse", "--is-shallow-repository") == "false"


def test_checkout_raso_busca_a_base_ausente(repo: Path, tmp_path: Path) -> None:
    base = _git(repo, "rev-parse", "HEAD")
    _commit(repo, "packages/x.py", "x = 1\n")
    shallow = tmp_path / "shallow"
    _git(tmp_path, "clone", "-q", "--depth=1", f"file://{repo}", str(shallow))
    assert base not in _git(shallow, "rev-list", "--all")
    assert _changed(shallow, base) == "run=false"


def _gate(tmp_path: Path, version: str) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    (tmp_path / "bin").mkdir()
    for name, body in (("go", GO_FAKE), ("golangci-lint", LINT_FAKE), ("git", GIT_FAKE)):
        tool = tmp_path / "bin" / name
        tool.write_text(body)
        tool.chmod(0o755)
    calls = tmp_path / "calls"
    env = os.environ | {
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}",
        "CALLS": str(calls),
        "LINT_VERSION": version,
    }
    result = subprocess.run(  # noqa: S603
        [BASH, str(SCRIPT), "gate"], env=env, check=False, capture_output=True, text=True
    )
    return result, calls.read_text().splitlines()


def test_gate_roda_os_passos_do_workflow_go_na_ordem(tmp_path: Path) -> None:
    result, calls = _gate(tmp_path, "2.14.0")
    assert result.returncode == 0, result.stderr
    assert calls == [
        "golangci-lint GOOS=unset version",
        "go GOOS=unset mod tidy",
        "git diff --exit-code go.mod go.sum",
        "go GOOS=unset generate ./...",
        "git diff --exit-code internal/apiclient/generated.go",
        "golangci-lint GOOS=unset run --timeout=5m",
        "golangci-lint GOOS=windows run --timeout=5m --enable-only depguard",
        "golangci-lint GOOS=unset fmt --diff",
        "go GOOS=unset vet ./...",
        "go GOOS=windows build -trimpath -o /dev/null ./cmd/dumpagent",
        "go GOOS=unset test -count=1 ./...",
    ]


def test_gate_recusa_golangci_lint_de_outra_versao(tmp_path: Path) -> None:
    result, calls = _gate(tmp_path, "2.16.0")
    assert result.returncode != 0
    assert "golangci_lint_version_mismatch expected=2.14.0" in result.stderr
    assert calls == ["golangci-lint GOOS=unset version"]


def _steps() -> list[dict[str, Any]]:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    return workflow["jobs"]["lint-test-coverage"]["steps"]


def test_job_required_roda_o_gate_go_por_ultimo_e_mesmo_com_python_vermelho() -> None:
    steps = _steps()
    detect = next(i for i, step in enumerate(steps) if step.get("id") == "go-changes")
    go_steps = steps[detect + 1 :]
    assert steps[detect]["if"] == "${{ !cancelled() }}"
    assert steps[detect]["env"]["BASE_SHA"] == (
        "${{ github.event.pull_request.base.sha || github.event.before }}"
    )
    assert go_steps[-1]["run"] == "bash scripts/ci_go_gate.sh gate"
    for step in go_steps:
        assert step["if"] == "${{ !cancelled() && steps.go-changes.outputs.run != 'false' }}"
    assert any("scripts/ci_python_gate.sh" in str(step.get("run")) for step in steps[:detect])
