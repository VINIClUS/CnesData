"""Gates A e B do env/prod e comparação do api_runtime_config sobre o JSON do tofu."""

import hashlib
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

type Node = dict[str, Any]

TASK = 'module.processing.aws_ecs_task_definition.processor["{}"]'
MODES = ("unit", "recovery", "audit")
MACHINE = "module.processing.aws_sfn_state_machine.processor[0]"
REPLACE = "delete,create"
REQUIRED = {TASK.format(mode): REPLACE for mode in MODES} | {
    MACHINE: "update",
}
UPDATE_ATTRIBUTES = {MACHINE: "definition"}
QUIET = (["no-op"], ["read"])
# The state keeps "" and {} where the config is null; the provider shows it only on replace.
PROVIDER_EMPTY: dict[str, tuple[object, ...]] = {
    "ipc_mode": ("", None),
    "pid_mode": ("", None),
    "tags": ({}, None),
}


class GateError(Exception):
    """Entrada fora do contrato do gate."""


def _resources(module: Node) -> list[Node]:
    found = list(module.get("resources", []))
    for child in module.get("child_modules", []):
        found += _resources(child)
    return found


def _image_digest(definitions: str) -> str:
    images = {item["image"] for item in json.loads(definitions)}
    if len(images) != 1:
        raise GateError(f"container_images={len(images)}")
    return images.pop().rpartition("@")[2]


def live_digest(state: Node) -> str:
    """Args: `tofu show -json` do state vivo.
    Returns: Digest comum às três task definitions do processor.
    Raises: GateError se faltar modo ou os digests divergirem.
    """
    found = {
        item["address"]: _image_digest(item["values"]["container_definitions"])
        for item in _resources(state["values"]["root_module"])
        if item["address"] in {TASK.format(mode) for mode in MODES}
    }
    if len(found) != len(MODES):
        raise GateError(f"live_digest=missing modes={len(found)}")
    if len(set(found.values())) != 1:
        raise GateError("live_digest=divergent")
    return next(iter(found.values()))


def changes(plan: Node) -> list[tuple[str, str]]:
    """Args: `tofu show -json` de um plano salvo.
    Returns: (address, ações) de cada resource_change que não é no-op nem read.
    """
    return [
        (item["address"], ",".join(item["change"]["actions"]))
        for item in plan.get("resource_changes", [])
        if item["change"]["actions"] not in QUIET
    ]


def summary(plan: Node) -> dict[str, int]:
    """Args: `tofu show -json` de um plano salvo.
    Returns: Contagem add/change/destroy no critério do `tofu plan`.
    """
    actions = [action for _, joined in changes(plan) for action in joined.split(",")]
    return {
        "add": actions.count("create"),
        "change": actions.count("update"),
        "destroy": actions.count("delete"),
    }


def gate_a(plan: Node) -> list[str]:
    """Args: Plano no digest vivo.
    Returns: Problemas; vazio só com 0 add, 0 change e 0 destroy.
    """
    return [f"unexpected address={address} actions={actions}" for address, actions in changes(plan)]


def _unknown(value: object) -> bool:
    if isinstance(value, dict):
        return any(_unknown(item) for item in value.values())
    if isinstance(value, list):
        return any(_unknown(item) for item in value)
    return value is True


def _changed(change: Node, count_unknown: bool) -> list[str]:
    before, after = change["before"] or {}, change["after"] or {}
    unknown = change.get("after_unknown") or {}
    keys = set(before) | set(after) | set(unknown)
    return sorted(
        key
        for key in keys
        if (count_unknown and _unknown(unknown.get(key)))
        or (not _unknown(unknown.get(key)) and before.get(key) != after.get(key))
    )


def _provider_empty(key: str, change: Node) -> bool:
    empty = PROVIDER_EMPTY.get(key)
    sides = ((change["before"] or {}).get(key), (change["after"] or {}).get(key))
    return empty is not None and all(side in empty for side in sides)


def _task_problems(address: str, change: Node, digest: str) -> list[str]:
    problems = []
    changed = [
        key for key in _changed(change, count_unknown=False) if not _provider_empty(key, change)
    ]
    if not set(changed) <= {"container_definitions"}:
        problems.append(f"attributes address={address} changed={','.join(changed)}")
    definitions = (change["after"] or {}).get("container_definitions")
    if not isinstance(definitions, str) or _image_digest(definitions) != digest:
        problems.append(f"image address={address} expected={digest}")
    return problems


def _change_problems(item: Node, digest: str) -> list[str]:
    address, change = item["address"], item["change"]
    actions = ",".join(sorted(change["actions"], reverse=True))
    expected = REQUIRED.get(address)
    if actions != expected:
        return [f"unexpected address={address} actions={','.join(change['actions'])}"]
    if address in UPDATE_ATTRIBUTES:
        changed = _changed(change, count_unknown=True)
        if changed != [UPDATE_ATTRIBUTES[address]]:
            return [f"attributes address={address} changed={','.join(changed)}"]
        return []
    return _task_problems(address, change, digest)


def gate_b(plan: Node, digest: str) -> list[str]:
    """Args: Plano num digest diferente do vivo e o digest pedido.
    Returns: Problemas fora de: replace das 3 task definitions e update da SFN; IAM nenhum.
    """
    active = [
        item for item in plan.get("resource_changes", []) if item["change"]["actions"] not in QUIET
    ]
    seen = {
        item["address"]: ",".join(sorted(item["change"]["actions"], reverse=True))
        for item in active
    }
    missing = [
        f"missing address={address} actions={actions}"
        for address, actions in REQUIRED.items()
        if seen.get(address) != actions
    ]
    return missing + [problem for item in active for problem in _change_problems(item, digest)]


def runtime_config(document: Node) -> dict[str, str]:
    """Args: Plano (`tofu show -json`) ou `tofu output -json api_runtime_config`.
    Returns: O mapa api_runtime_config.
    Raises: GateError se o plano não trouxer a saída.
    """
    if "planned_values" not in document:
        return document
    output = document["planned_values"].get("outputs", {}).get("api_runtime_config")
    if output is None or "value" not in output:
        raise GateError("api_runtime_config=missing")
    return output["value"]


def compare_config(document: Node, expected: dict[str, str]) -> list[str]:
    """Args: Documento do tofu e o config.json vivo.
    Returns: Uma linha por chave divergente, só com o nome e o tipo, nunca o valor.
    """
    actual = runtime_config(document)
    return [
        f"config key={key} mismatch={_mismatch(key, actual, expected)}"
        for key in sorted(set(actual) | set(expected))
        if actual.get(key) != expected.get(key)
    ]


def _mismatch(key: str, actual: dict[str, str], expected: dict[str, str]) -> str:
    if key not in expected:
        return "unexpected"
    return "missing" if key not in actual else "value"


def canonical_sha256(config: dict[str, str]) -> str:
    """Args: Mapa do config. Returns: sha256 do JSON compacto com chaves ordenadas."""
    rendered = json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(rendered).hexdigest()


def _emit(line: str) -> None:
    sys.stdout.write(f"{line}\n")


def _load(path: str) -> Node:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _report(label: str, plan: Node, problems: list[str]) -> int:
    for address, actions in changes(plan):
        _emit(f"change actions={actions} address={address}")
    for name, output in sorted(plan.get("output_changes", {}).items()):
        if output["actions"] != ["no-op"]:
            _emit(f"output actions={','.join(output['actions'])} name={name}")
    counts = summary(plan)
    _emit(f"summary add={counts['add']} change={counts['change']} destroy={counts['destroy']}")
    for problem in problems:
        _emit(f"problem {problem}")
    _emit(f"gate={label} result={'fail' if problems else 'pass'} problems={len(problems)}")
    return 1 if problems else 0


def _config(document: str, fixture: str) -> int:
    loaded = _load(document)
    problems = compare_config(loaded, _load(fixture))
    _emit(f"config sha256={canonical_sha256(runtime_config(loaded))}")
    for problem in problems:
        _emit(f"problem {problem}")
    _emit(f"config result={'fail' if problems else 'pass'} problems={len(problems)}")
    return 1 if problems else 0


def main(argv: Sequence[str]) -> int:
    """Args: live-digest STATE | gate-a PLAN | gate-b PLAN DIGEST | config DOCUMENT FIXTURE.
    Returns: 0 se o gate passa, 1 se falha, 2 em entrada inválida.
    """
    try:
        match list(argv):
            case ["live-digest", state]:
                _emit(live_digest(_load(state)))
                return 0
            case ["gate-a", plan]:
                return _report("a", _load(plan), gate_a(_load(plan)))
            case ["gate-b", plan, digest]:
                return _report("b", _load(plan), gate_b(_load(plan), digest))
            case ["config", document, fixture]:
                return _config(document, fixture)
            case _:
                sys.stderr.write("error usage=live-digest|gate-a|gate-b|config\n")
                return 2
    except (GateError, KeyError, ValueError, OSError) as error:
        sys.stderr.write(f"error {type(error).__name__}={error}\n")
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
