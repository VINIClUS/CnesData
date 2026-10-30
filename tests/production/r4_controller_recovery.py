"""Atribuição exata de pais e volumes e fechamento físico das configurações R4."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from processor_container_support import ENVIRONMENT, FIXED_FLAGS
from r4_controller_journal import DurableLog, RecoveryTransport, sync_directory, write_all
from r4_controller_state import (
    EMPTY_CONFIG,
    HEX,
    RecoveryState,
    anchored_directory,
    array,
    canonical,
    mapping,
    number,
    open_directory,
    owned,
    path_identity,
    read_owned,
    require,
)


class RecoveryIO:
    """Limita cada chamada Docker à conta e ao transporte público aceito."""

    def __init__(self, state: RecoveryState, log: DurableLog) -> None:
        self.state, self.log = state, log
        self.transport = RecoveryTransport(
            state.authority.path("recovery_config"), log, state.budget
        )

    def inspect(self, name: str, kind: str) -> dict[str, Any]:
        """Returns: objeto exato ou ausência tipificada sem substituir falhas."""
        return self.transport.inspect(name, kind, self.state.budget.timeout())

    def command(self, arguments: list[str]) -> str:
        """Returns: stdout somente de comando bem-sucedido dentro do saldo."""
        return self.transport.command(arguments, self.state.budget.timeout())


def _labels(state: RecoveryState) -> dict[str, str]:
    raw = state.authority.raw
    return {"io.cnesdata.r4.run": raw["run_id"], "io.cnesdata.r4.phase": raw["phase"]}


def _single_id(value: Any) -> str:
    require(isinstance(value, str), "cid_type")
    lines = value.splitlines()
    require(len(lines) == 1 and HEX.fullmatch(lines[0]), "cid_single")
    return lines[0]


def _prefix(state: RecoveryState) -> list[str]:
    config = state.ledger["docker_config"]["path"]
    return ["/usr/bin/docker", "--config", config, "--context", "default"]


def _terminal(row: dict[str, Any], state: RecoveryState) -> str | None:
    candidates = []
    for command in state.ledger["commands"]:
        argv = mapping(command).get("argv", [])
        if argv[:6] == [*_prefix(state), "create"] and row["name"] in argv:
            candidates.append(command)
    if not candidates:
        return None
    require(len(candidates) == 1, "create_terminal_count")
    command = candidates[0]
    _validate_create(row, command, state)
    matches = [
        event
        for event in state.facts["original_journal"]
        if event.get("event") == "finished" and event.get("argv") == command["argv"]
    ]
    require(len(matches) == 1, "create_journal_terminal")
    require(
        {k: v for k, v in matches[0].items() if k != "event"} == command, "create_terminal_drift"
    )
    require(command.get("code") == 0 and not command.get("error"), "create_terminal_failed")
    return _single_id(command.get("stdout"))


def _validate_create(row: dict[str, Any], command: dict[str, Any], state: RecoveryState) -> None:
    args = ["create", "--name", row["name"], "--cidfile", row["cidfile"], *FIXED_FLAGS]
    for key, value in _labels(state).items():
        args.extend(["--label", f"{key}={value}"])
    argv = command["argv"]
    offset = len(_prefix(state)) + len(args)
    if argv[offset : offset + 1] == ["--read-only"]:
        args.append("--read-only")
    for key, value in {**ENVIRONMENT, "CNES_R4_RUN_TOKEN": state.authority.raw["run_id"]}.items():
        args.extend(["--env", f"{key}={value}"])
    probe = Path(__file__).with_name("processor_container_probe.py").read_text()
    args.extend([state.authority.raw["image_id"], "-I", "-B", "-c", probe])
    require(argv == [*_prefix(state), *args], "create_intent")


def _attribution(row: dict[str, Any], observed: dict[str, Any], state: RecoveryState) -> str:
    sources = []
    if "id" in row:
        require(isinstance(row["id"], str) and HEX.fullmatch(row["id"]), "ledger_cid")
        sources.append(row["id"])
    cidfile = owned(state.authority.root, row.get("cidfile"))
    require(cidfile.parent == state.authority.path("runtime"), "cidfile_root")
    if cidfile.exists():
        sources.append(_single_id(read_owned(state.authority.root, str(cidfile)).decode()))
    terminal = _terminal(row, state)
    if terminal is not None:
        sources.append(terminal)
    require("id" in row or terminal is not None, "provisional_intent_terminal")
    if observed:
        sources.append(observed.get("Id"))
    require(sources and all(value == sources[0] for value in sources), "cid_disagreement")
    require(isinstance(sources[0], str) and HEX.fullmatch(sources[0]), "cid_format")
    return sources[0]


def validate_parent(
    row: dict[str, Any], observed: dict[str, Any], state: RecoveryState
) -> dict[str, Any]:
    """Returns: identidade completa do pai após concordância de todas as fontes."""
    name = row.get("name")
    prefix = f"cnes-r4-{state.authority.raw['run_id']}-{state.authority.raw['phase']}-"
    require(isinstance(name, str) and name.startswith(prefix) and "/" not in name, "parent_name")
    assert isinstance(name, str)
    previous = row.get("inspect") or state.facts.get("parents", {}).get(name)
    cid = _attribution(row, observed, state)
    if not row.get("removed"):
        require(number(row.get("deadline")) == state.budget.deadline(cid), "ledger_deadline")
    if not observed:
        require(isinstance(previous, dict) and previous, "missing_child_history")
        observed = previous
    require(observed.get("Id") == cid and observed.get("Name") == "/" + name, "parent_identity")
    require(isinstance(observed.get("Created"), str) and observed["Created"], "parent_created")
    config = mapping(observed.get("Config"))
    require(observed.get("Image") == state.authority.raw["image_id"], "parent_image")
    require(config.get("Image") == state.authority.raw["image_id"], "parent_config_image")
    labels = mapping(config.get("Labels"))
    require(all(labels.get(key) == value for key, value in _labels(state).items()), "parent_labels")
    if previous:
        require(
            all(previous.get(key) == observed.get(key) for key in ("Id", "Created", "Mounts")),
            "parent_replaced",
        )
    _mounts(array(observed.get("Mounts")))
    return observed


def _mounts(mounts: list[Any]) -> None:
    destinations = []
    for value in mounts:
        row = mapping(value)
        name = row.get("Name")
        require(isinstance(name, str) and name and "/" not in name, "mount_name")
        require(row.get("Type") == "volume", "mount_type")
        require(row.get("Source") == f"/var/lib/docker/volumes/{name}/_data", "mount_source")
        destinations_allowed = {"/tmp", "/logs", "/data"}  # noqa: S108
        require(row.get("Destination") in destinations_allowed, "mount_destination")
        require(type(row.get("RW")) is bool, "mount_rw")
        destinations.append(row["Destination"])
    require(len(destinations) == len(set(destinations)), "mount_duplicate")


def _named_intent(name: str, state: RecoveryState) -> None:
    args = ["volume", "create"]
    for key, value in _labels(state).items():
        args.extend(["--label", f"{key}={value}"])
    argv = [*_prefix(state), *args, name]
    terminals = [row for row in state.ledger["commands"] if row.get("argv") == argv]
    require(len(terminals) == 1 and terminals[0].get("code") == 0, "volume_intent")
    require(terminals[0].get("stdout") == name + "\n", "volume_terminal")
    matches = [
        row
        for row in state.facts["original_journal"]
        if row.get("event") == "finished" and row.get("argv") == argv
    ]
    require(
        len(matches) == 1 and {k: v for k, v in matches[0].items() if k != "event"} == terminals[0],
        "volume_journal",
    )


def validate_volume(name: str, observed: dict[str, Any], state: RecoveryState) -> dict[str, Any]:
    """Returns: cadeia imutável do volume, incluindo origem anônima comprovada."""
    chain = mapping(state.facts["children"].get(name))
    require(chain.get("kind") in {"anonymous", "named"}, "volume_kind")
    if observed:
        require(observed.get("Name") == name and observed.get("CreatedAt"), "volume_identity")
        if "created" not in chain:
            chain["created"] = observed["CreatedAt"]
        require(observed["CreatedAt"] == chain["created"], "volume_replaced")
    require(isinstance(chain.get("created"), str) and chain["created"], "volume_created_missing")
    if chain["kind"] == "anonymous":
        require(HEX.fullmatch(name), "anonymous_name")
        origin = chain.get("parent")
        parents = state.facts["parents"].values()
        require(
            any(
                parent["Id"] == origin and any(m["Name"] == name for m in parent["Mounts"])
                for parent in parents
            ),
            "anonymous_origin",
        )
    else:
        require(
            name.startswith(
                f"cnes-r4-{state.authority.raw['run_id']}-{state.authority.raw['phase']}-v"
            ),
            "named_namespace",
        )
        _named_intent(name, state)
        if observed:
            labels = mapping(observed.get("Labels"))
            require(
                all(labels.get(key) == value for key, value in _labels(state).items()),
                "volume_labels",
            )
    return chain


def _prepare(io: RecoveryIO) -> None:
    state = io.state
    previous_children = state.facts.get("children", {})
    state.facts["children"] = json.loads(canonical(state.ledger["volumes"]))
    for name, chain in previous_children.items():
        state.facts["children"].setdefault(name, json.loads(canonical(chain)))
    state.facts.setdefault("parents", {})
    names, ids = set(), set()
    for value in state.ledger["containers"]:
        row = mapping(value)
        require(row.get("name") not in names, "duplicate_parent_name")
        observed = io.inspect(row["name"], "container")
        parent = validate_parent(row, observed, state)
        require(parent["Id"] not in ids, "duplicate_parent_id")
        same = io.inspect(parent["Id"], "container")
        require(same == observed, "parent_name_id_disagree")
        names.add(row["name"])
        ids.add(parent["Id"])
        state.facts["parents"][row["name"]] = parent
        _discover_children(parent, state)
    for name in state.facts["children"]:
        observed = io.inspect(name, "volume")
        validate_volume(name, observed, state)
        if name in previous_children:
            require(previous_children[name] == state.facts["children"][name], "child_origin_drift")
    io.log.append(
        "ownership_reconciled",
        {"parents": state.facts["parents"], "children": state.facts["children"]},
    )


def _discover_children(parent: dict[str, Any], state: RecoveryState) -> None:
    children = state.facts["children"]
    for mount in parent["Mounts"]:
        name = mount["Name"]
        if name not in children:
            require(HEX.fullmatch(name), "unknown_named_mount")
            children[name] = {"kind": "anonymous", "parent": parent["Id"]}


def _remove_parents(io: RecoveryIO) -> None:
    state = io.state
    for row in state.ledger["containers"]:
        expected = state.facts["parents"][row["name"]]
        observed = io.inspect(row["name"], "container")
        validate_parent(row, observed, state)
        require(io.inspect(expected["Id"], "container") == observed, "parent_reinspect_id")
        if observed:
            io.log.append(
                "parent_remove_intent", {"parent": expected, "children": state.facts["children"]}
            )
            io.command(["rm", "--force", expected["Id"]])
        require(not io.inspect(row["name"], "container"), "parent_name_remaining")
        require(not io.inspect(expected["Id"], "container"), "parent_id_remaining")
        io.log.append("parent_absent", {"name": row["name"], "id": expected["Id"]})


def _remove_volumes(io: RecoveryIO) -> None:
    state = io.state
    for name in state.facts["children"]:
        observed = io.inspect(name, "volume")
        validate_volume(name, observed, state)
        consumers = io.command(["ps", "-aq", "--filter", f"volume={name}"]).splitlines()
        for cid in consumers:
            require(HEX.fullmatch(cid), "consumer_id")
            consumer = io.inspect(cid, "container")
            require(consumer and consumer.get("Id") == cid, "unknown_consumer")
        require(not consumers, "volume_consumers")
        if observed:
            io.log.append(
                "volume_remove_intent", {"name": name, "chain": state.facts["children"][name]}
            )
            require(io.inspect(name, "volume") == observed, "volume_reinspect")
            require(
                not io.command(["ps", "-aq", "--filter", f"volume={name}"]).splitlines(),
                "volume_consumer_race",
            )
            io.command(["volume", "rm", name])
        require(not io.inspect(name, "volume"), "volume_remaining")
        io.log.append("volume_absent", {"name": name})


def _final(io: RecoveryIO) -> None:
    state = io.state
    for name, parent in state.facts["parents"].items():
        require(not io.inspect(name, "container"), "final_parent_name")
        require(not io.inspect(parent["Id"], "container"), "final_parent_id")
    for name in state.facts["children"]:
        require(not io.inspect(name, "volume"), "final_volume")
    label = f"label=io.cnesdata.r4.run={state.authority.raw['run_id']}"
    require(not io.command(["ps", "-aq", "--filter", label]).strip(), "final_container_inventory")
    require(
        not io.command(["volume", "ls", "-q", "--filter", label]).strip(), "final_volume_inventory"
    )
    io.log.append("resources_absent", {})


def _config_paths(state: RecoveryState) -> tuple[Path, Path]:
    original = owned(state.authority.root, state.ledger["docker_config"]["path"])
    recovery = state.authority.path("recovery_config")
    require(original != recovery and not original.is_relative_to(recovery), "config_overlap")
    require(not recovery.is_relative_to(original), "config_overlap")
    return original, recovery


def _validate_config(path: Path, state: RecoveryState) -> list[int] | None:
    owned(state.authority.root, str(path))
    if not path.exists():
        return None
    physical = path_identity(path)
    entries = list(path.iterdir())
    intended = str(path) in state.facts.get("config_remove_intents", [])
    require(entries == [path / "config.json"] or (intended and not entries), "config_entries")
    if entries:
        require(read_owned(state.authority.root, str(entries[0])) == EMPTY_CONFIG, "config_bytes")
    previous = state.facts.get("config_identities", {}).get(str(path))
    require(previous is None or previous == physical, "config_replaced")
    return physical


def prepare_configs(state: RecoveryState, log: DurableLog) -> None:
    """Valida ambos os configs antes de qualquer operação externa."""
    original, recovery = _config_paths(state)
    state.facts.setdefault("config_identities", {})
    for path in (original, recovery):
        physical = _validate_config(path, state)
        if physical is not None:
            state.facts["config_identities"][str(path)] = physical
    if not recovery.exists() or not (recovery / "config.json").exists():
        log.append("recovery_config_create_intent", {"path": str(recovery)})
        recovery.mkdir(mode=0o700, exist_ok=True)
        fd = os.open(
            recovery / "config.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
        try:
            write_all(fd, EMPTY_CONFIG)
            os.fsync(fd)
        finally:
            os.close(fd)
        sync_directory(recovery)
        sync_directory(recovery.parent)
        state.facts["config_identities"][str(recovery)] = path_identity(recovery)
        log.append("recovery_config_created", {"path": str(recovery)})
    log.append("configs_validated", {"paths": [str(original), str(recovery)]})


def close_configs(state: RecoveryState, log: DurableLog) -> None:
    """Remove somente config.json e diretórios próprios após a última leitura Docker."""
    for path in _config_paths(state):
        physical = _validate_config(path, state)
        if physical is None:
            continue
        intents = state.facts.setdefault("config_remove_intents", [])
        if str(path) not in intents:
            intents.append(str(path))
        log.append("config_remove_intent", {"path": str(path), "identity": physical})
        _remove_config(path, physical, state)
        sync_directory(path.parent)
        log.append("config_absent", {"path": str(path)})
    require(
        all(not path.exists() and not path.is_symlink() for path in _config_paths(state)),
        "configs_present",
    )


def _remove_config(path: Path, physical: list[int], state: RecoveryState) -> None:
    require(path_identity(path) == physical, "config_remove_race")
    parent_fd = open_directory(path.parent)
    try:
        directory_fd = open_directory(path, physical)
        try:
            anchor = anchored_directory(directory_fd, path, physical)
            require({entry.name for entry in anchor.iterdir()} <= {"config.json"}, "config_entries")
            config = path / "config.json"
            if config.exists():
                require(
                    read_owned(state.authority.root, str(config)) == EMPTY_CONFIG, "config_bytes"
                )
                (anchored_directory(directory_fd, path, physical) / "config.json").unlink()
                os.fsync(directory_fd)
            require(
                path_identity(path) == physical and not list(path.iterdir()), "config_rmdir_race"
            )
            (anchored_directory(parent_fd, path.parent) / path.name).rmdir()
        finally:
            os.close(directory_fd)
    finally:
        os.close(parent_fd)


def recover(state: RecoveryState, log: DurableLog) -> dict[str, Any]:
    """Returns: CLOSED somente com ausência exata de todos os recursos e configs."""
    require(state.facts.get("process_stop", {}).get("group_empty") is True, "process_stop_missing")
    prepare_configs(state, log)
    io = RecoveryIO(state, log)
    endpoint = io.command(
        ["context", "inspect", "default", "--format", "{{json .Endpoints.docker.Host}}"]
    )
    require(json.loads(endpoint) == "unix:///var/run/docker.sock", "local_endpoint")
    _prepare(io)
    _remove_parents(io)
    _remove_volumes(io)
    _final(io)
    close_configs(state, log)
    require(state.budget.remaining() > 0, "runtime_exhausted")
    return {
        "status": "CLOSED",
        "cleanup": {"containers": [], "volumes": [], "configs_absent": True},
    }
