"""Registro nativo por digest; revisões e runtime completo aguardam etapas posteriores."""

import json
import shutil
import subprocess
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from re import sub
from typing import Any, NamedTuple, cast

import pytest
from _processing_digest import INVALID_DIGESTS, assert_digest_rejected

type Node = dict[str, Any]
type Tofu = tuple[str, dict[str, str]]
type Artifacts = dict[str, dict[str, object]]
type Plans = dict[str, Node]
type Registration = tuple[str, str, str, str]

ROOT_RUN, NULL_RUN = "raiz_avalia_processing", "raiz_processing_nulo"
DIGEST_A, DIGEST_B = "sha256:" + "a" * 64, "sha256:" + "b" * 64
A_RUN, B_RUN = "raiz_processing_digest_a", "raiz_processing_digest_b"
MODULE_SOURCE = "../../modules/processing"
RUN_INPUTS = {
    ROOT_RUN: {},
    NULL_RUN: {"image_digest": None},
    A_RUN: {"image_digest": DIGEST_A},
    B_RUN: {"image_digest": DIGEST_B},
}
COMMAND_MODES = {(): "unit", ("recover-once",): "recovery", ("dispatch-outbox-once",): "audit"}
MOCK_PROVIDERS = 'mock_provider "aws" {}\n\nmock_provider "aws" {\n  alias = "global_edge"\n}\n'
PLAN_ARGUMENTS = (
    "test",
    "-no-color",
    "-json",
    "-verbose",
    "-test-directory=.terraform/processing-tests",
)


class NativePlans(NamedTuple):
    plans: Plans
    configuration: Node


def _native_result(
    tofu: Tofu, root: Path, arguments: Sequence[str], label: str
) -> subprocess.CompletedProcess[str]:
    argv = [tofu[0], f"-chdir={root}", *arguments]
    result = subprocess.run(  # noqa: S603
        argv, check=False, capture_output=True, cwd=root, env=tofu[1], text=True
    )
    evidence = Path(tofu[1]["TF_DATA_DIR"])
    (evidence / f"{label}.stdout").write_text(result.stdout, encoding="utf-8")
    (evidence / f"{label}.stderr").write_text(result.stderr, encoding="utf-8")
    command = {"argv": argv, "cwd": str(root), "environment": tofu[1], "rc": result.returncode}
    (evidence / f"{label}.command.json").write_text(
        json.dumps(command, indent=2) + "\n", encoding="utf-8"
    )
    return result


def _successful_plans(result: subprocess.CompletedProcess[str], expected: set[str]) -> Plans:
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
    if statuses != dict.fromkeys(expected, "pass") or diagnostics or set(plans) != expected:
        pytest.fail(f"setup_error statuses={statuses!r} diagnostics={diagnostics!r}")
    if not all(plan.get("resource_changes") for plan in plans.values()):
        pytest.fail("setup_error native_plan=empty")
    return cast("Plans", plans)


def _suite(shared: Node, runs: Mapping[str, Node]) -> str:
    return MOCK_PROVIDERS + "".join(
        f'\nrun "{name}" {{\n  command = plan\n  variables {{\n'
        + "\n".join(f"    {key} = {json.dumps(value)}" for key, value in (shared | inputs).items())
        + "\n  }\n}\n"
        for name, inputs in runs.items()
    )


def _save_plans(evidence: Path, label: str, plans: Plans) -> None:
    for name, plan in plans.items():
        (evidence / f"{label}.{name}.plan.json").write_text(
            json.dumps(plan, indent=2) + "\n", encoding="utf-8"
        )


def _managed_resources(plan: Node, kind: str) -> list[Node]:
    return [
        resource
        for resource in plan["resource_changes"]
        if resource["mode"] == "managed" and resource["type"] == kind
    ]


def _configuration_address(address: str) -> str:
    return sub(r'\[(?:\d+|"(?:[^"\\]|\\.)*")\]', "", address)


def _configuration_resources(module: Node, prefix: str = "") -> Iterator[tuple[str, Node]]:
    for resource in module.get("resources", []):
        yield f"{prefix}{resource['address']}", resource
    for name, call in module.get("module_calls", {}).items():
        yield from _configuration_resources(call["module"], f"{prefix}module.{name}.")


def _module_names(configuration: Node, root: Path, source: str) -> list[str]:
    target = (root / source).resolve()
    return [
        name
        for name, call in configuration["root_module"].get("module_calls", {}).items()
        if (root / call["source"]).resolve() == target
    ]


def _module_resources(plan: Node, configuration: Node, root: Path, source: str) -> list[Node]:
    prefixes = tuple(f"module.{name}." for name in _module_names(configuration, root, source))
    return [
        resource
        for resource in plan["resource_changes"]
        if resource["mode"] == "managed"
        and _configuration_address(resource["address"]).startswith(prefixes)
    ]


def _computed_fields(resource: Node, configuration: Node, schema: Node, fields: set[str]) -> Node:
    configured = dict(_configuration_resources(configuration["root_module"]))[
        _configuration_address(resource["address"])
    ]
    attributes = schema["provider_schemas"][resource["provider_name"]]["resource_schemas"][
        resource["type"]
    ]["block"]["attributes"]
    if fields & configured.get("expressions", {}).keys():
        pytest.fail(f"setup_error computed_field_configured={resource['address']}")
    if not all(attributes[field].get("computed") is True for field in fields):
        pytest.fail(f"setup_error field_not_computed={resource['address']}")
    return configured


def _role_identity(resource: Node, configuration: Node, schema: Node, account: str) -> Node:
    configured = _computed_fields(resource, configuration, schema, {"arn", "id"})
    expressions, values = configured.get("expressions", {}), resource["change"]["after"]
    name, path = values.get("name"), values.get("path")
    if "name" not in expressions or not isinstance(name, str) or not name:
        pytest.fail(f"setup_error iam_identity_name={resource['address']}")
    if path is None and "path" not in expressions:
        path = "/"
    if not isinstance(path, str) or not path.startswith("/") or not path.endswith("/"):
        pytest.fail(f"setup_error iam_identity_path={resource['address']}")
    return {
        "address": resource["address"],
        "fields": {
            "arn": {
                "value": f"arn:aws:iam::{account}:role{path}{name}",
                "source": {"account_id": account, "name": name, "path": path},
            },
            "id": {"value": name, "source": {"name": name}},
        },
        "configured_expressions": expressions,
        "provider": resource["provider_name"],
        "type": resource["type"],
    }


def _repository_identity(resource: Node, configuration: Node, schema: Node, account: str) -> Node:
    configured = _computed_fields(resource, configuration, schema, {"repository_url"})
    provider = configuration["provider_config"][configured["provider_config_key"]]
    region = provider["expressions"]["region"].get("constant_value")
    name = resource["change"]["after"].get("name")
    if (
        provider["name"] != "aws"
        or provider.get("alias")
        or region != "us-east-2"
        or "name" not in configured["expressions"]
        or not isinstance(name, str)
        or not name
    ):
        pytest.fail(f"setup_error repository_identity={resource['address']}")
    return {
        "address": resource["address"],
        "fields": {
            "repository_url": {
                "value": f"{account}.dkr.ecr.{region}.amazonaws.com/{name}",
                "source": {"account_id": account, "region": region, "name": name},
            }
        },
        "configured_expressions": configured["expressions"],
        "provider": resource["provider_name"],
        "type": resource["type"],
    }


def _identity_overrides(plan: Node, configuration: Node, schema: Node, root: Path) -> list[Node]:
    account = plan["variables"]["shared_outputs"]["value"]["account_id"]
    roles = [
        r
        for r in _module_resources(plan, configuration, root, "../../modules/runtime-iam")
        if r["type"] == "aws_iam_role"
    ]
    repositories = [
        r
        for r in _module_resources(plan, configuration, root, "../../modules/processor-registry")
        if r["type"] == "aws_ecr_repository"
    ]
    if len(roles) != 4 or len(repositories) != 1:
        pytest.fail(f"setup_error identity_producers roles={len(roles)} repos={len(repositories)}")
    return [_role_identity(role, configuration, schema, account) for role in roles] + [
        _repository_identity(repositories[0], configuration, schema, account)
    ]


def _override_hcl(identities: list[Node]) -> str:
    return "\n".join(
        f"override_resource {{\n  target = {item['address']}\n  values = "
        + json.dumps({field: data["value"] for field, data in item["fields"].items()})
        + "\n}\n"
        for item in identities
    )


def _provider_schema(tofu: Tofu, root: Path, artifacts: Artifacts) -> Node:
    configuration = cast("Node", artifacts["configuration"])
    sources = {
        p["full_name"] for p in configuration["provider_config"].values() if p["name"] == "aws"
    }
    if len(sources) != 1:
        pytest.fail(f"setup_error schema_provider_sources={sources!r}")
    source = sources.pop()
    version = cast("Node", artifacts["version"])["provider_selections"][source]
    directory = Path(tofu[1]["TF_DATA_DIR"]) / "processing-provider-schema"
    directory.mkdir(exist_ok=False)
    data = directory / "data"
    data.mkdir()
    context = (tofu[0], tofu[1] | {"TF_DATA_DIR": str(data)})
    required = json.dumps({"source": source, "version": f"={version}"})
    tooling = f"terraform {{\n  required_providers {{\n    aws = {required}\n  }}\n}}\n"
    (directory / "main.tf").write_text(tooling, encoding="utf-8")
    lock = directory / ".terraform.lock.hcl"
    shutil.copyfile(root / ".terraform.lock.hcl", lock)
    lock.chmod(0o444)
    results = {}
    commands = {
        "init": ("init", "-backend=false", "-input=false", "-lockfile=readonly"),
        "schema": ("providers", "schema", "-json"),
        "version": ("version", "-json"),
    }
    for label, arguments in commands.items():
        result = _native_result(context, directory, arguments, f"processing-schema-{label}")
        if result.returncode != 0:
            pytest.fail(f"setup_error provider_schema_{label} rc={result.returncode}")
        results[label] = result.stdout
    schema = json.loads(results["schema"])
    selected = json.loads(results["version"])["provider_selections"]
    if selected != {source: version} or source not in schema["provider_schemas"]:
        pytest.fail(f"setup_error schema_provider_selection={selected!r}")
    if lock.read_bytes() != (root / ".terraform.lock.hcl").read_bytes():
        pytest.fail("setup_error schema_lock_changed")
    return cast("Node", schema)


def _discovered_identities(
    tofu: Tofu, root: Path, artifacts: Artifacts, shared: Node
) -> list[Node]:
    configuration = cast("Node", artifacts["configuration"])
    evidence = Path(tofu[1]["TF_DATA_DIR"])
    suite = _suite(shared, {ROOT_RUN: {}})
    (root / ".terraform/processing-tests/processing.tftest.hcl").write_text(suite, encoding="utf-8")
    (evidence / "processing-discovery.tftest.hcl").write_text(suite, encoding="utf-8")
    discovery = _successful_plans(
        _native_result(tofu, root, PLAN_ARGUMENTS, "processing-discovery"), {ROOT_RUN}
    )
    _save_plans(evidence, "processing-discovery", discovery)
    if discovery[ROOT_RUN]["configuration"] != configuration:
        pytest.fail("setup_error discovery_configuration_mismatch")
    schema = _provider_schema(tofu, root, artifacts)
    identities = _identity_overrides(discovery[ROOT_RUN], configuration, schema, root)
    (evidence / "processing-identity-overrides.json").write_text(
        json.dumps(identities, indent=2) + "\n", encoding="utf-8"
    )
    return identities


@pytest.fixture(scope="module")
def processing_native(
    tofu_context: Tofu,
    tofu_artifacts: Artifacts,
    prod_root: Path,
    valid_shared_outputs: dict[str, object],
) -> Iterator[NativePlans]:
    directory = prod_root / ".terraform" / "processing-tests"
    directory.mkdir(parents=True, exist_ok=False)
    evidence = Path(tofu_context[1]["TF_DATA_DIR"])
    shared = {"shared_outputs": valid_shared_outputs}
    configuration = cast("Node", tofu_artifacts["configuration"])
    try:
        identities = _discovered_identities(tofu_context, prod_root, tofu_artifacts, shared)
        suite = _suite(shared, RUN_INPUTS) + _override_hcl(identities)
        (directory / "processing.tftest.hcl").write_text(suite, encoding="utf-8")
        (evidence / "processing-native.tftest.hcl").write_text(suite, encoding="utf-8")
        plans = _successful_plans(
            _native_result(tofu_context, prod_root, PLAN_ARGUMENTS, "processing-native"),
            set(RUN_INPUTS),
        )
        _save_plans(evidence, "processing-native", plans)
        if any(plan["configuration"] != configuration for plan in plans.values()):
            pytest.fail("setup_error configuration_mismatch")
        (evidence / "processing-native.config.json").write_text(
            json.dumps(configuration, indent=2) + "\n", encoding="utf-8"
        )
        (evidence / "processing-native.artifacts.json").write_text(
            json.dumps(tofu_artifacts, indent=2) + "\n", encoding="utf-8"
        )
        yield NativePlans(plans, configuration)
    finally:
        shutil.rmtree(directory)


@pytest.fixture(scope="module")
def processing_plan(processing_native: NativePlans) -> Node:
    return processing_native.configuration


def _producers(plan: Node, configuration: Node, root: Path) -> tuple[Node, str, dict[str, str]]:
    repositories = [
        r
        for r in _module_resources(plan, configuration, root, "../../modules/processor-registry")
        if r["type"] == "aws_ecr_repository"
    ]
    roles = [
        r
        for r in _module_resources(plan, configuration, root, "../../modules/runtime-iam")
        if r["type"] == "aws_iam_role"
    ]
    assert len(repositories) == 1, f"processing_own_repositories={len(repositories)}"
    tasks = {role["index"]: role["change"]["after"]["arn"] for role in roles if "index" in role}
    executions = [role["change"]["after"]["arn"] for role in roles if "index" not in role]
    assert set(tasks) == set(COMMAND_MODES.values()), f"processing_task_role_modes={tasks!r}"
    assert len(roles) == 4, f"processing_role_count={len(roles)}"
    assert len(executions) == 1, f"processing_execution_role_count={len(executions)}"
    assert len(set(tasks.values()) | set(executions)) == 4, "processing_role_identities=aliased"
    return repositories[0], executions[0], tasks


def _registration_tuple(
    task: Node, roles: dict[str, str], execution: str, expected: str
) -> tuple[str, Registration]:
    assert task["change"]["actions"] == ["create"], f"processing_task_actions={task['address']}"
    values = task["change"]["after"]
    containers = json.loads(values["container_definitions"])
    assert len(containers) == 1, f"processing_containers={containers!r}"
    assert containers[0].get("name") == "processor", f"processing_container={containers[0]!r}"
    container = containers[0]
    command = container.get("command", [])
    assert isinstance(command, list), f"processing_command={command!r}"
    mode = COMMAND_MODES.get(tuple(command))
    assert mode is not None, f"processing_mode_command={command!r}"
    family = values.get("family")
    assert isinstance(family, str), f"processing_family_type={type(family)!r}"
    assert family, f"processing_family={family!r}"
    assert values.get("task_role_arn") == roles[mode], f"processing_task_role mode={mode}"
    assert values.get("execution_role_arn") == execution, f"processing_execution_role mode={mode}"
    image = container.get("image")
    assert image == expected, f"processing_image mode={mode} expected={expected!r} actual={image!r}"
    return mode, (family, image, values["task_role_arn"], values["execution_role_arn"])


def _registration_tuples(
    plan: Node, configuration: Node, root: Path, digest: str
) -> dict[str, Registration]:
    tasks = _managed_resources(plan, "aws_ecs_task_definition")
    assert len(tasks) == 3, f"processing_task_definitions expected=3 actual={len(tasks)}"
    repository, execution, roles = _producers(plan, configuration, root)
    prefixes = {f"module.{name}" for name in _module_names(configuration, root, MODULE_SOURCE)}
    instances = [
        child
        for child in plan["planned_values"]["root_module"].get("child_modules", [])
        if _configuration_address(child["address"]) in prefixes and child.get("resources")
    ]
    assert len(instances) == 1, f"processing_nonempty_instances={len(instances)}"
    registrations: dict[str, Registration] = {}
    expected = f"{repository['change']['after']['repository_url']}@{digest}"
    for task in tasks:
        assert task["address"].startswith(instances[0]["address"] + "."), (
            f"processing_foreign_task={task['address']}"
        )
        mode, registration = _registration_tuple(task, roles, execution, expected)
        assert mode not in registrations, f"processing_duplicate_mode={mode}"
        registrations[mode] = registration
    assert set(registrations) == set(COMMAND_MODES.values()), f"processing_modes={registrations!r}"
    assert len({item[0] for item in registrations.values()}) == 3, "processing_families=duplicated"
    return registrations


def test_raiz_instancia_processing_uma_vez(processing_plan: Node, prod_root: Path) -> None:
    calls = processing_plan["root_module"].get("module_calls", {})
    module = (prod_root / MODULE_SOURCE).resolve()
    consumers = [
        name for name, call in calls.items() if (prod_root / call["source"]).resolve() == module
    ]
    assert consumers == ["processing"], (
        f"processing_root_consumers expected=['processing'] actual={consumers!r}"
    )


def test_bootstrap_nulo_nao_registra_tasks(processing_native: NativePlans, prod_root: Path) -> None:
    for name in (ROOT_RUN, NULL_RUN):
        plan = processing_native.plans[name]
        assert plan["variables"]["image_digest"] == {"value": None}, f"processing_null_input={name}"
        assert not _managed_resources(plan, "aws_ecs_task_definition"), (
            f"processing_null_tasks={name}"
        )
        _producers(plan, processing_native.configuration, prod_root)
        logs = [
            r
            for r in _managed_resources(plan, "aws_cloudwatch_log_group")
            if r["change"]["after"].get("name") == "/ecs/cnesdata-prod-processor"
        ]
        assert len(logs) == 1, f"processing_null_log_groups={len(logs)}"


def test_digest_registra_tres_modos_no_repositorio_proprio(
    processing_native: NativePlans, prod_root: Path
) -> None:
    _registration_tuples(
        processing_native.plans[A_RUN], processing_native.configuration, prod_root, DIGEST_A
    )


def test_outro_digest_altera_imagem_dos_tres_modos(
    processing_native: NativePlans, prod_root: Path
) -> None:
    other = _registration_tuples(
        processing_native.plans[B_RUN], processing_native.configuration, prod_root, DIGEST_B
    )
    first = _registration_tuples(
        processing_native.plans[A_RUN], processing_native.configuration, prod_root, DIGEST_A
    )
    for mode in COMMAND_MODES.values():
        assert first[mode][0] == other[mode][0], f"processing_family_changed mode={mode}"
        assert first[mode][1] != other[mode][1], f"processing_digest_not_consumed mode={mode}"
        assert first[mode][2:] == other[mode][2:], f"processing_roles_changed mode={mode}"


@pytest.mark.parametrize("case", INVALID_DIGESTS, ids=[case[0] for case in INVALID_DIGESTS])
def test_image_uri_exige_digest(
    processing_native: NativePlans, tofu_context: Tofu, prod_root: Path, case: tuple[str, str]
) -> None:
    evidence = Path(tofu_context[1]["TF_DATA_DIR"])
    identities = json.loads((evidence / "processing-identity-overrides.json").read_text())
    shared = {
        "shared_outputs": processing_native.plans[ROOT_RUN]["variables"]["shared_outputs"]["value"]
    }
    name = "digest_" + case[0].replace("-", "_")
    label = "processing-" + name
    suite = _suite(shared, {name: {"image_digest": case[1]}}) + _override_hcl(identities)
    directory = prod_root / ".terraform/processing-digest-tests"
    directory.mkdir(exist_ok=False)
    try:
        (directory / "digest.tftest.hcl").write_text(suite, encoding="utf-8")
        (evidence / f"{label}.tftest.hcl").write_text(suite, encoding="utf-8")
        arguments = (*PLAN_ARGUMENTS[:-1], "-test-directory=.terraform/processing-digest-tests")
        result = _native_result(tofu_context, prod_root, arguments, label)
        assert_digest_rejected(result, (prod_root, processing_native.configuration), case)
    finally:
        shutil.rmtree(directory)
