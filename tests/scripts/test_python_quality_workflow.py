"""Contract tests for the python-quality workflow suites."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/python-quality.yml"
SUITE = re.compile(r"\bpytest\s+(tests/[\w/]+?)/?(?=\s)")


def _suites() -> list[tuple[str, str]]:
    workflow = cast("dict[str, Any]", yaml.safe_load(WORKFLOW.read_text(encoding="utf-8")))
    found: list[tuple[str, str]] = []
    for name, job in workflow["jobs"].items():
        for step in job.get("steps", []):
            found.extend((name, match) for match in SUITE.findall(step.get("run", "") + " "))
    return found


def test_jobs_do_python_quality_rodam_suites_com_modulos_de_teste() -> None:
    suites = _suites()
    assert suites
    vazias = [(job, path) for job, path in suites if not any((ROOT / path).rglob("test_*.py"))]
    assert vazias == []
