"""Autoridade, caminhos próprios e conta cumulativa da recuperação R4."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

HEX = re.compile(r"[0-9a-f]{64}")
EMPTY_CONFIG = b"{}\n"


def require(condition: object, reason: str) -> None:
    """Raises: RuntimeError se a condição obrigatória não for satisfeita."""
    if not condition:
        raise RuntimeError(f"recovery_held reason={reason}")


def mapping(value: Any) -> dict[str, Any]:
    """Returns: objeto JSON validado como dicionário."""
    require(isinstance(value, dict), "object_type")
    return value


def array(value: Any) -> list[Any]:
    """Returns: objeto JSON validado como lista."""
    require(isinstance(value, list), "array_type")
    return value


def number(value: Any) -> float:
    """Returns: número finito não negativo."""
    require(type(value) in {int, float}, "number_type")
    require(math.isfinite(value) and value >= 0, "number_range")
    return float(value)


def canonical(value: Any) -> bytes:
    """Returns: representação JSON canônica sem números não finitos."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha(value: bytes) -> str:
    """Returns: SHA256 dos bytes fornecidos."""
    return hashlib.sha256(value).hexdigest()


def path_identity(path: Path) -> list[int]:
    """Returns: identidade física de diretório sem seguir links."""
    observed = path.lstat()
    require(stat.S_ISDIR(observed.st_mode), "directory_type")
    return [observed.st_dev, observed.st_ino]


def owned(root: Path, value: Any) -> Path:
    """Returns: caminho absoluto contido na raiz e sem componentes simbólicos."""
    require(isinstance(value, str), "path_type")
    path = Path(value)
    require(path.is_absolute() and ".." not in path.parts, "absolute_path")
    require(path.is_relative_to(root), "path_escape")
    for part in (path, *path.parents):
        require(not part.is_symlink(), "path_symlink")
    require(path == path.resolve(strict=False), "path_spelling")
    return path


def read_owned(root: Path, value: Any) -> bytes:
    """Returns: bytes de arquivo regular próprio, aberto sem seguir links."""
    path = owned(root, value)
    expected = path.lstat()
    require(stat.S_ISREG(expected.st_mode) and expected.st_size <= 8388608, "file_type_size")
    directory = open_directory(path.parent)
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
    finally:
        os.close(directory)
    try:
        actual = os.fstat(fd)
        require((actual.st_dev, actual.st_ino) == (expected.st_dev, expected.st_ino), "file_race")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            return stream.read(8388609)
    finally:
        os.close(fd)


def open_directory(path: Path, expected: list[int] | None = None) -> int:
    """Returns: descritor obtido percorrendo cada diretório sem seguir links."""
    require(path.is_absolute() and ".." not in path.parts, "directory_absolute")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in path.parts[1:]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        current = os.fstat(fd)
        require([current.st_dev, current.st_ino] == path_identity(path), "directory_race")
        require(
            expected is None or [current.st_dev, current.st_ino] == expected, "directory_identity"
        )
    except BaseException:
        os.close(fd)
        raise
    return fd


def anchored_directory(fd: int, path: Path, expected: list[int] | None = None) -> Path:
    """Returns: caminho ancorado no descritor após conferir a identidade atual."""
    current = os.fstat(fd)
    require([current.st_dev, current.st_ino] == path_identity(path), "directory_replaced")
    require(expected is None or [current.st_dev, current.st_ino] == expected, "directory_identity")
    return Path(f"/proc/self/fd/{fd}")


@dataclass
class Authority:
    raw: dict[str, Any]
    root: Path
    sha256: str
    source: Path = field(init=False)

    def path(self, key: str) -> Path:
        """Returns: caminho próprio declarado na autoridade."""
        return owned(self.root, self.raw["paths"][key])

    def supervisor(self) -> Path:
        """Returns: diretório canônico de supervisão fora das configurações."""
        value = self.raw["paths"].get("supervisor", str(self.root / "supervisor"))
        return owned(self.root, value)


@dataclass
class ChildRecipe:
    argv: tuple[str, ...]
    max_creations: int
    closure: dict[str, str]


@dataclass
class Budget:
    accounting: dict[str, Any]

    def __post_init__(self) -> None:
        account = self.accounting
        require(account.get("boot_id") == boot_id(), "account_boot")
        number(account.get("last_monotonic"))
        elapsed = number(account.get("elapsed_seconds"))
        ids = array(account.get("container_ids"))
        require(all(isinstance(cid, str) and HEX.fullmatch(cid) for cid in ids), "account_ids")
        require(len(ids) == len(set(ids)) and len(ids) <= 20, "account_count")
        deadlines = mapping(account.get("id_deadlines"))
        require(set(deadlines) <= set(ids), "account_deadline_ids")
        for deadline in deadlines.values():
            number(deadline)
        phases = account.get("phase_elapsed_seconds")
        if phases is not None:
            require(sum(number(v) for v in mapping(phases).values()) == elapsed, "phase_elapsed")
        phase_ids = account.get("phase_container_ids")
        if phase_ids is not None:
            joined = [cid for rows in mapping(phase_ids).values() for cid in array(rows)]
            require(len(joined) == len(set(joined)) and set(joined) == set(ids), "phase_ids")
        require(time.monotonic() >= account["last_monotonic"], "clock_backward")

    def observe(self) -> float:
        """Returns: tempo cumulativo atualizado sem renovar a janela."""
        account = self.accounting
        require(account["boot_id"] == boot_id(), "account_boot")
        now = time.monotonic()
        previous = number(account["last_monotonic"])
        require(math.isfinite(now) and now >= previous, "clock_backward")
        delta = now - previous
        account["elapsed_seconds"] = number(account["elapsed_seconds"]) + delta
        account["last_monotonic"] = now
        if "phase_elapsed_seconds" in account:
            phases = account["phase_elapsed_seconds"]
            phases["controller"] = number(phases.get("controller", 0)) + delta
        return account["elapsed_seconds"]

    def remaining(self) -> float:
        """Returns: saldo da janela cumulativa de novecentos segundos."""
        return max(0.0, 900 - self.observe())

    def timeout(self) -> float:
        """Returns: timeout Docker limitado pelo saldo atual."""
        remaining = self.remaining()
        require(remaining > 0, "runtime_exhausted")
        return min(5.0, remaining)

    def active_allowance(self) -> float:
        """Returns: saldo ativo após preservar trezentos segundos."""
        remaining = self.remaining()
        require(remaining > 300, "cleanup_reserve")
        return min(600.0, remaining - 300)

    def deadline(self, container_id: str) -> float:
        """Returns: deadline original do identificador exato."""
        require(container_id in self.accounting["id_deadlines"], "missing_id_deadline")
        return number(self.accounting["id_deadlines"][container_id])

    def admit_child(self, recipe: ChildRecipe) -> None:
        """Raises: RuntimeError se não houver saldo e identidade admissíveis."""
        self.active_allowance()
        require(recipe.max_creations == 0, "live_creation_fence_pending")
        require(len(self.accounting["container_ids"]) < 20, "creation_budget")
        now = self.accounting["last_monotonic"]
        require(
            all(value > now for value in self.accounting["id_deadlines"].values()), "id_expired"
        )

    def restore(self, saved: dict[str, Any]) -> None:
        """Restaura uma observação durável sem diminuir tempo ou identificadores."""
        current = self.accounting
        require(saved.get("boot_id") == current["boot_id"], "saved_boot")
        require(saved.get("container_ids") == current["container_ids"], "saved_ids")
        require(saved.get("id_deadlines") == current["id_deadlines"], "saved_deadlines")
        require(number(saved.get("elapsed_seconds")) >= current["elapsed_seconds"], "saved_elapsed")
        advance = number(saved.get("last_monotonic")) - number(current["last_monotonic"])
        require(advance >= 0, "saved_clock")
        require(
            saved["elapsed_seconds"] >= current["elapsed_seconds"] + advance - 0.000001,
            "saved_time_debit",
        )
        validated = Budget(json.loads(canonical(saved)))
        self.accounting = validated.accounting
        self.observe()


@dataclass
class RecoveryState:
    authority: Authority
    budget: Budget
    facts: dict[str, Any]

    @property
    def ledger(self) -> dict[str, Any]:
        """Returns: cópia validada do ledger original, nunca sobrescrita."""
        return self.facts["ledger"]


def boot_id() -> str:
    """Returns: identidade do boot Linux observada no momento da chamada."""
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def approved_recipe(authority: Authority) -> ChildRecipe:
    """Returns: única receita inerte com limite de criação revisado igual a zero."""
    child = mapping(authority.raw.get("child"))
    expected = [sys.executable, "-I", "-B", "-S", "-c", "import time; time.sleep(4)"]
    require(child.get("argv") == expected, "live_creation_fence_pending")
    require(child.get("env") == {"PATH": "/usr/bin:/bin"}, "child_environment")
    return ChildRecipe(tuple(expected), 0, authority.raw["frozen_files"])


def load_authority(raw: bytes, path: Path, output: Path) -> Authority:
    """Returns: autoridade validada com diretório de saída canônico."""
    value = mapping(json.loads(raw))
    require(value.get("schema_version") == "cnesdata.r4.controller.v1", "authority_schema")
    require(re.fullmatch(r"[0-9a-f]{32}", str(value.get("run_id", ""))), "run_id")
    require(value.get("phase") in {"baseline", "green"}, "phase")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", str(value.get("image_id", ""))), "image_id")
    root = path.parent
    authority = Authority(value, root, sha(raw))
    authority.source = path
    paths = mapping(value.get("paths"))
    required = {"runtime", "ledger", "journal", "recovery_config"}
    require(required <= set(paths) <= required | {"supervisor"}, "paths")
    for key in paths:
        authority.path(key)
    require(authority.path("ledger").parent == authority.path("runtime"), "ledger_root")
    require(authority.path("journal").parent == authority.path("runtime"), "journal_root")
    require(output == authority.supervisor(), "supervisor_path")
    require(output != root and not output.is_relative_to(authority.path("runtime")), "output_root")
    require(not output.is_relative_to(authority.path("recovery_config")), "output_config")
    mapping(value.get("accounting"))
    process = mapping(value.get("process"))
    require(type(process.get("pid")) is int and process["pid"] > 1, "process_pid")
    require(process.get("pgid") == process["pid"], "process_group")
    require(isinstance(process.get("start_ticks"), str), "process_ticks")
    approved_recipe(authority)
    return authority


def build_evidence(authority: Authority) -> None:
    """Valida a evidência aceita restaurando exatamente o ambiente anterior."""
    import processor_container_evidence

    build = mapping(authority.raw.get("build"))
    path = owned(authority.root, build.get("path"))
    require(sha(read_owned(authority.root, str(path))) == build.get("sha256"), "build_hash")
    bridge = {
        "CNES_PROCESSOR_IMAGE_ID": authority.raw["image_id"],
        "CNES_PROCESSOR_IMAGE_EVIDENCE": str(path),
        "CNES_PROCESSOR_BUILD_SHA256": build["sha256"],
    }
    previous = {key: os.environ.get(key) for key in bridge}
    try:
        os.environ.update(bridge)
        record, expected = processor_container_evidence.evidence()
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
    require(expected == build["sha256"], "build_digest")
    require(record["run_id"] == authority.raw["run_id"], "build_run")
    require(record["phase"] == authority.raw["phase"], "build_phase")


def load_inputs(authority: Authority) -> dict[str, Any]:
    """Returns: entradas originais validadas e seus hashes imutáveis."""
    build_evidence(authority)
    ledger_bytes = read_owned(authority.root, str(authority.path("ledger")))
    ledger = mapping(json.loads(ledger_bytes))
    for key in ("run_id", "phase", "image_id"):
        require(ledger.get(key) == authority.raw[key], f"ledger_{key}")
    require(ledger.get("build_json_sha256") == authority.raw["build"]["sha256"], "ledger_build")
    probe = Path(__file__).with_name("processor_container_probe.py")
    require(ledger.get("probe_sha256") == sha(probe.read_bytes()), "ledger_probe")
    validate_ledger(ledger, authority)
    config = mapping(ledger.get("docker_config"))
    original = owned(authority.root, config.get("path"))
    require(original == authority.path("runtime") / "docker-config", "original_config_path")
    require(config.get("owner") == authority.raw["run_id"], "config_owner")
    require(config.get("contents_sha256") == sha(EMPTY_CONFIG), "config_hash")
    require(not authority.supervisor().is_relative_to(original), "output_original_config")
    journal_bytes = read_owned(authority.root, str(authority.path("journal")))
    journal = parse_journal(journal_bytes)
    return {
        "ledger": ledger,
        "original_journal": journal,
        "inputs": {"ledger": sha(ledger_bytes), "journal": sha(journal_bytes)},
    }


def parse_journal(raw: bytes) -> list[dict[str, Any]]:
    """Returns: comandos originais completos com pares de intenção e terminal."""
    require(not raw or raw.endswith(b"\n"), "original_journal_torn")
    rows = [mapping(json.loads(line)) for line in raw.splitlines()]
    pending: dict[str, Any] | None = None
    for row in rows:
        require(isinstance(row.get("argv"), list), "original_argv")
        if row.get("event") == "started":
            require(pending is None, "original_overlapping")
            pending = row
        else:
            require(row.get("event") == "finished" and pending is not None, "original_terminal")
            assert pending is not None
            require(row["argv"] == pending["argv"] and "code" in row, "original_uncertain")
            pending = None
    require(pending is None, "original_pending")
    return rows


def validate_ledger(ledger: dict[str, Any], authority: Authority) -> None:
    """Valida os tipos e as raízes das identidades antes de qualquer chamada Docker."""
    prefix = f"cnes-r4-{authority.raw['run_id']}-{authority.raw['phase']}-"
    for value in array(ledger.get("containers")):
        row = mapping(value)
        name = row.get("name")
        require(isinstance(name, str) and name.startswith(prefix), "ledger_name")
        assert isinstance(name, str)
        require(re.fullmatch(r"[a-zA-Z0-9_.-]+", name), "ledger_name_characters")
        cidfile = owned(authority.root, row.get("cidfile"))
        require(cidfile.parent == authority.path("runtime"), "ledger_cidfile_root")
        number(row.get("deadline"))
        if "inspect" in row:
            mapping(row["inspect"])
    for name, value in mapping(ledger.get("volumes")).items():
        require(
            isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9_.-]+", name), "ledger_volume_name"
        )
        require(HEX.fullmatch(name) or name.startswith(prefix + "v"), "ledger_volume_namespace")
        require(mapping(value).get("kind") in {"named", "anonymous"}, "ledger_volume_kind")
    for value in array(ledger.get("commands")):
        row = mapping(value)
        argv = array(row.get("argv"))
        require(all(isinstance(arg, str) for arg in argv), "ledger_argv")
        require(
            argv[:5]
            == [
                "/usr/bin/docker",
                "--config",
                mapping(ledger.get("docker_config")).get("path"),
                "--context",
                "default",
            ],
            "ledger_argv_prefix",
        )
