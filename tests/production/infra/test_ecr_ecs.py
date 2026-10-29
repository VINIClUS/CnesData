import json
import shutil
import subprocess
from collections.abc import Iterator, Sequence
from pathlib import Path
from re import sub
from typing import Any, cast

import pytest

type Node = dict[str, Any]
type Tofu = tuple[str, dict[str, str]]
type Artifacts = dict[str, dict[str, object]]

ROOT_RUN = "raiz_avalia_registry"
PRODUCT_NAMESPACE = "cnesdata-prod"
MOCK_PROVIDERS = 'mock_provider "aws" {}\n\nmock_provider "aws" {\n  alias = "global_edge"\n}\n'


def _native_result(
    tofu: Tofu, root: Path, arguments: Sequence[str]
) -> subprocess.CompletedProcess[str]:
    argv = [tofu[0], f"-chdir={root}", *arguments]
    result = subprocess.run(  # noqa: S603
        argv, check=False, capture_output=True, cwd=root, env=tofu[1], text=True
    )
    evidence = Path(tofu[1]["TF_DATA_DIR"])
    (evidence / "registry-native.stdout").write_text(result.stdout, encoding="utf-8")
    (evidence / "registry-native.stderr").write_text(result.stderr, encoding="utf-8")
    command = {"argv": argv, "cwd": str(root), "environment": tofu[1], "rc": result.returncode}
    (evidence / "registry-native.command.json").write_text(
        json.dumps(command, indent=2) + "\n", encoding="utf-8"
    )
    return result


def _successful_plan(result: subprocess.CompletedProcess[str]) -> Node:
    if result.returncode != 0:
        pytest.fail(
            f"setup_error command=registry-plan rc={result.returncode} "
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
    if statuses.get(ROOT_RUN) != "pass" or diagnostics or not plans.get(ROOT_RUN):
        pytest.fail(f"setup_error statuses={statuses!r} diagnostics={diagnostics!r}")
    plan = plans[ROOT_RUN]
    if not plan.get("resource_changes"):
        pytest.fail("setup_error native_plan=empty")
    return cast("Node", plan)


@pytest.fixture(scope="module")
def registry_plan(
    tofu_context: Tofu,
    tofu_artifacts: Artifacts,
    prod_root: Path,
    valid_shared_outputs: dict[str, object],
) -> Iterator[tuple[Node, Node]]:
    directory = prod_root / ".terraform" / "registry-tests"
    directory.mkdir(parents=True, exist_ok=False)
    inputs = json.dumps(valid_shared_outputs, separators=(",", ":"))
    suite = (
        MOCK_PROVIDERS
        + f'\nrun "{ROOT_RUN}" {{\n  command = plan\n'
        + f"  variables {{\n    shared_outputs = {inputs}\n  }}\n}}\n"
    )
    try:
        (directory / "registry.tftest.hcl").write_text(suite, encoding="utf-8")
        arguments = (
            "test",
            "-no-color",
            "-json",
            "-verbose",
            "-test-directory=.terraform/registry-tests",
        )
        result = _native_result(tofu_context, prod_root, arguments)
        plan = _successful_plan(result)
        evidence = Path(tofu_context[1]["TF_DATA_DIR"])
        (evidence / "registry-native.plan.json").write_text(
            json.dumps(plan, indent=2) + "\n", encoding="utf-8"
        )
        configuration = cast("Node", tofu_artifacts["configuration"])
        (evidence / "registry-native.config.json").write_text(
            json.dumps(configuration, indent=2) + "\n", encoding="utf-8"
        )
        (evidence / "registry-native.artifacts.json").write_text(
            json.dumps(tofu_artifacts, indent=2) + "\n", encoding="utf-8"
        )
        yield plan, configuration
    finally:
        shutil.rmtree(directory)


def _configuration_resources(module: Node, prefix: str = "") -> Iterator[tuple[str, Node]]:
    for resource in module.get("resources", []):
        yield f"{prefix}{resource['address']}", resource
    for name, call in module.get("module_calls", {}).items():
        yield from _configuration_resources(call["module"], f"{prefix}module.{name}.")


def _managed_resources(plan: Node, kind: str) -> list[Node]:
    return [
        resource
        for resource in plan["resource_changes"]
        if resource["mode"] == "managed" and resource["type"] == kind
    ]


def _configuration_address(address: str) -> str:
    return sub(r'\[(?:\d+|"(?:[^"\\]|\\.)*")\]', "", address)


def _assert_product_provider(resource: Node, configuration: Node) -> None:
    resources = dict(_configuration_resources(configuration["root_module"]))
    configured = resources[_configuration_address(resource["address"])]
    provider = configuration["provider_config"][configured["provider_config_key"]]
    assert provider["name"] == "aws", f"registry_provider={provider!r}"
    assert not provider.get("alias"), f"registry_provider_alias={provider.get('alias')!r}"
    region = provider["expressions"]["region"].get("constant_value")
    assert region == "us-east-2", f"registry_region={region!r}"
    if "region" in configured.get("expressions", {}):
        evaluated_region = resource["change"]["after"].get("region")
        assert evaluated_region == "us-east-2", f"registry_evaluated_region={evaluated_region!r}"
    assert resource["change"]["actions"] == ["create"], (
        f"registry_actions={resource['change']['actions']!r}"
    )


def _assert_untagged_policy(policy: str) -> None:
    rules = json.loads(policy)["rules"]
    assert len(rules) == 1, f"registry_lifecycle_rule_count={len(rules)}"
    rule = rules[0]
    priority = rule.get("rulePriority")
    assert type(priority) is int, f"registry_lifecycle_priority_type={type(priority)!r}"
    assert priority > 0, f"registry_lifecycle_priority={priority!r}"
    assert rule["action"] == {"type": "expire"}, f"registry_lifecycle_action={rule['action']!r}"
    expected = {
        "tagStatus": "untagged",
        "countType": "sinceImagePushed",
        "countUnit": "days",
        "countNumber": 7,
    }
    assert rule["selection"] == expected, f"registry_lifecycle_selection={rule['selection']!r}"


def test_ecr_scan_on_push_e_lifecycle_limitado(registry_plan: tuple[Node, Node]) -> None:
    plan, configuration = registry_plan
    repositories = _managed_resources(plan, "aws_ecr_repository")
    owned = [
        resource
        for resource in repositories
        if resource["change"]["after"]["name"] == PRODUCT_NAMESPACE
        or resource["change"]["after"]["name"].startswith(f"{PRODUCT_NAMESPACE}-")
    ]
    assert len(owned) == 1, (
        f"registry_owned_private_repository expected=1 actual={len(owned)} "
        f"names={[resource['change']['after']['name'] for resource in repositories]!r}"
    )
    repository = owned[0]
    values = repository["change"]["after"]
    _assert_product_provider(repository, configuration)
    assert values["image_tag_mutability"] == "IMMUTABLE", (
        f"registry_tag_mutability={values['image_tag_mutability']!r}"
    )
    assert values["image_scanning_configuration"] == [{"scan_on_push": True}], (
        f"registry_scanning={values['image_scanning_configuration']!r}"
    )
    assert values["force_delete"] is False, f"registry_force_delete={values['force_delete']!r}"
    policies = [
        resource
        for resource in _managed_resources(plan, "aws_ecr_lifecycle_policy")
        if resource["change"]["after"]["repository"] == values["name"]
    ]
    assert len(policies) == 1, f"registry_related_lifecycle expected=1 actual={len(policies)}"
    _assert_product_provider(policies[0], configuration)
    _assert_untagged_policy(policies[0]["change"]["after"]["policy"])
