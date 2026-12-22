"""Dublês do runner da matriz de aceitação: executor falso, repositório e leitura do JSON."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from scripts.acceptance_catalog import Case, Step, pytest_step
from scripts.run_acceptance_matrix import Catalog, GitReader, GitState, StepOutcome, main

if TYPE_CHECKING:
    from pathlib import Path

COMMIT = "a" * 40
_JUNIT = (
    '<testsuites><testsuite name="s" tests="{tests}" failures="{failures}" errors="0" '
    'skipped="{skipped}"/></testsuites>'
)


@dataclass
class _Executor:
    outcomes: dict[str, tuple[int, int, int, int]] = field(default_factory=dict)
    calls: list[str] = field(default_factory=list)
    write_junit: bool = True
    junit_body: str | None = None

    def __call__(self, step: Step, junit: Path, basetemp: Path) -> StepOutcome:
        target = step.argv[-1]
        self.calls.append(target)
        code, tests, failures, skipped = self.outcomes.get(target, (0, 1, 0, 0))
        body = _JUNIT.format(tests=tests, failures=failures, skipped=skipped)
        if step.junit and self.write_junit:
            junit.write_text(self.junit_body or body, encoding="utf-8")
        return StepOutcome(code, f"saida alvo={target}\n")


def _git(head: str = COMMIT, dirty: tuple[str, ...] = (), tracked: bool = False) -> GitReader:
    return lambda _root, _evidence: GitState(head, dirty, tracked)


def _repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    for name in ("test_a.py", "test_b.py", "test_stripe.py"):
        path = root / "tests" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("def test_caso():\n    assert True\n", encoding="utf-8")
    return root


def _suite(case_id: str, target: str = "tests/test_a.py", stripe: bool = False) -> Case:
    return Case(case_id, "requisito", steps=(pytest_step(target),), stripe=stripe)


def _catalog(root: Path, *cases: Case, required: tuple[str, ...] | None = None) -> Catalog:
    ids = tuple(case.case_id for case in cases)
    return Catalog(tuple(cases), ids if required is None else required, root)


def _argv(tmp_path: Path, billing: str = "disabled") -> list[str]:
    return [
        "--commit",
        COMMIT,
        "--profile",
        "aws",
        "--billing",
        billing,
        "--evidence-dir",
        str(tmp_path / "evidence"),
    ]


def _run(
    tmp_path: Path,
    catalog: Catalog,
    executor: _Executor,
    billing: str = "disabled",
) -> int:
    return main(_argv(tmp_path, billing), catalog, executor, _git())


def _matrix_path(tmp_path: Path) -> Path:
    [path] = (tmp_path / "evidence").glob("*/acceptance-matrix.json")
    return path


def _matrix(tmp_path: Path) -> dict[str, object]:
    return json.loads(_matrix_path(tmp_path).read_text(encoding="utf-8"))


def _statuses(tmp_path: Path) -> dict[str, str]:
    cases = _matrix(tmp_path)["cases"]
    assert isinstance(cases, list)
    return {case["case_id"]: case["status"] for case in cases}
