"""Contract tests for the canonical Sonar workflow."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/sonar.yml"


def _workflow() -> dict[str, Any]:
    return cast("dict[str, Any]", yaml.safe_load(WORKFLOW.read_text(encoding="utf-8")))


def _triggers(workflow: dict[str, Any]) -> dict[str, Any]:
    if "on" in workflow:
        return cast("dict[str, Any]", workflow["on"])
    for key, value in workflow.items():
        if key is True:
            return cast("dict[str, Any]", value)
    raise AssertionError("workflow trigger block is missing")


def test_workflow_direciona_analise_de_source_para_develop_e_mantem_prs() -> None:
    triggers = _triggers(_workflow())
    assert triggers["pull_request"]["branches"] == ["main", "develop"]
    assert triggers["push"]["branches"] == ["develop"]
    assert triggers["workflow_dispatch"] is None


def test_dispatch_manual_so_analisa_develop() -> None:
    jobs = _workflow()["jobs"]
    assert set(jobs) == {"dispatch-ref-guard", "sonar"}
    assert jobs["dispatch-ref-guard"]["if"] == "${{ github.event_name == 'workflow_dispatch' }}"
    assert "refs/heads/develop" in jobs["dispatch-ref-guard"]["steps"][0]["run"]
    assert jobs["sonar"]["if"] == (
        "${{ github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/develop' }}"
    )


def test_actions_usam_commits_imutaveis_das_mesmas_tags_oficiais() -> None:
    steps = _workflow()["jobs"]["sonar"]["steps"]
    expected = {
        "actions/checkout": "11d5960a326750d5838078e36cf38b85af677262",
        "actions/setup-python": "a26af69be951a213d495a4c3e4e4022e16d87065",
        "astral-sh/setup-uv": "cec208311dfd045dd5311c1add060b2062131d57",
        "actions/setup-go": "40f1582b2485089dde7abd97c1529aa768e1baff",
        "oven-sh/setup-bun": "0c5077e51419868618aeaa5fe8019c62421857d6",
        "SonarSource/sonarqube-scan-action": "22918119ff8e1ca75a623e15c8296b6ea4fbe28f",
    }
    actual = {
        step["uses"].split("@")[0]: step["uses"].split("@")[1].split()[0]
        for step in steps
        if "uses" in step
    }
    assert actual == expected
    assert all(len(commit) == 40 for commit in actual.values())
