"""Guarda inicial da composição; contratos ECS e de runtime aguardam etapas posteriores."""

import json
import shutil
import subprocess
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any, cast

import pytest

type Node = dict[str, Any]
type Tofu = tuple[str, dict[str, str]]
type Artifacts = dict[str, dict[str, object]]

ROOT_RUN = "raiz_avalia_processing"
MODULE_SOURCE = "../../modules/processing"
MOCK_PROVIDERS = 'mock_provider "aws" {}\n\nmock_provider "aws" {\n  alias = "global_edge"\n}\n'


def _native_result(
    tofu: Tofu, root: Path, arguments: Sequence[str]
) -> subprocess.CompletedProcess[str]:
    argv = [tofu[0], f"-chdir={root}", *arguments]
    result = subprocess.run(  # noqa: S603
        argv, check=False, capture_output=True, cwd=root, env=tofu[1], text=True
    )
    evidence = Path(tofu[1]["TF_DATA_DIR"])
    (evidence / "processing-native.stdout").write_text(result.stdout, encoding="utf-8")
    (evidence / "processing-native.stderr").write_text(result.stderr, encoding="utf-8")
    command = {"argv": argv, "cwd": str(root), "environment": tofu[1], "rc": result.returncode}
    (evidence / "processing-native.command.json").write_text(
        json.dumps(command, indent=2) + "\n", encoding="utf-8"
    )
    return result


def _successful_plan(result: subprocess.CompletedProcess[str]) -> Node:
    if result.returncode != 0:
        pytest.fail(
            f"setup_error command=processing-plan rc={result.returncode} "
            f"stdout={result.stdout!r} stderr={result.stderr!r}"
        )
    statuses, plans, diagnostics = {}, {}, []
    for line in result.stdout.splitlines():
        message = json.loads(line)
        kind = message.get("type")
        if kind == "test_run":
            statuses[message["test_run"]["run"]] = message["test_run"]["status"]
        if kind == "test_plan":
            plans[message["@testrun"]] = message["test_plan"]
        if kind == "diagnostic" and message["diagnostic"]["severity"] == "error":
            diagnostics.append(message["diagnostic"])
    if statuses != {ROOT_RUN: "pass"} or diagnostics or not plans.get(ROOT_RUN):
        pytest.fail(f"setup_error statuses={statuses!r} diagnostics={diagnostics!r}")
    plan = plans[ROOT_RUN]
    if not plan.get("resource_changes"):
        pytest.fail("setup_error native_plan=empty")
    return cast("Node", plan)


@pytest.fixture(scope="module")
def processing_plan(
    tofu_context: Tofu,
    tofu_artifacts: Artifacts,
    prod_root: Path,
    valid_shared_outputs: dict[str, object],
) -> Iterator[Node]:
    directory = prod_root / ".terraform" / "processing-tests"
    directory.mkdir(parents=True, exist_ok=False)
    inputs = json.dumps(valid_shared_outputs, separators=(",", ":"))
    suite = (
        MOCK_PROVIDERS
        + f'\nrun "{ROOT_RUN}" {{\n  command = plan\n'
        + f"  variables {{\n    shared_outputs = {inputs}\n  }}\n}}\n"
    )
    evidence = Path(tofu_context[1]["TF_DATA_DIR"])
    try:
        (directory / "processing.tftest.hcl").write_text(suite, encoding="utf-8")
        (evidence / "processing-native.tftest.hcl").write_text(suite, encoding="utf-8")
        arguments = (
            "test",
            "-no-color",
            "-json",
            "-verbose",
            "-test-directory=.terraform/processing-tests",
        )
        plan = _successful_plan(_native_result(tofu_context, prod_root, arguments))
        configuration = cast("Node", tofu_artifacts["configuration"])
        for suffix, value in (
            ("plan", plan),
            ("config", configuration),
            ("artifacts", tofu_artifacts),
        ):
            (evidence / f"processing-native.{suffix}.json").write_text(
                json.dumps(value, indent=2) + "\n", encoding="utf-8"
            )
        yield configuration
    finally:
        shutil.rmtree(directory)


def test_raiz_instancia_processing_uma_vez(processing_plan: Node, prod_root: Path) -> None:
    calls = processing_plan["root_module"].get("module_calls", {})
    module = (prod_root / MODULE_SOURCE).resolve()
    consumers = [
        name for name, call in calls.items() if (prod_root / call["source"]).resolve() == module
    ]
    assert consumers == ["processing"], (
        f"processing_root_consumers expected=['processing'] actual={consumers!r}"
    )
