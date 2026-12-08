"""budget-probe: só dispatch, sem permissões, runner hospedado; só imprime o balde de rate limit do GITHUB_TOKEN."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import yaml

ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = ROOT / ".github/workflows/budget-probe.yml"


def _workflow() -> dict[str, Any]:
    return cast("dict[str, Any]", yaml.safe_load(WORKFLOW.read_text(encoding="utf-8")))


def test_budget_probe_so_roda_por_dispatch_sem_permissoes() -> None:
    workflow = _workflow()
    triggers = workflow.get("on", workflow.get(True))
    assert triggers == {"workflow_dispatch": None}
    assert workflow["permissions"] == {}
    assert set(workflow["jobs"]) == {"probe"}


def test_budget_probe_usa_runner_hospedado_e_so_le_rate_limit() -> None:
    job = _workflow()["jobs"]["probe"]
    assert job["runs-on"] == "ubuntu-latest" and job["timeout-minutes"] == 2
    assert [step["run"] for step in job["steps"]] == [
        "gh api rate_limit --jq '.resources.core | \"github_budget used=\\(.used) remaining=\\(.remaining) reset=\\(.reset)\"'"
    ]
    assert set(job["steps"][0]["env"]) == {"GH_TOKEN"}
