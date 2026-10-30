"""Entrada pública e fechamento de fontes do controlador externo R4."""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from r4_controller_journal import DurableLog
    from r4_controller_state import Authority, RecoveryState

HELPER_SHA256 = {
    "r4_controller_state.py": "a143eb26d7789e480037cfbd96cf2a33820a37be2f78930077f8c5315636cfb4",
    "r4_controller_journal.py": "c9d61acea438a46efa3022b17be7778f1980c31d3703b48d51c7dcf09e8f348f",
    "r4_controller_process.py": "0f74acc672e9a7825d6ea5da98680274b5e72565a329d848c3cee34008f9ba22",
    "r4_controller_recovery.py": "aeb1833958319f9d3371a9ab67b356eca337de8a6e12b6ff1ffeb6dfee6b48b3",
}
ACCEPTED_FILES = {
    "r4_controller.py",
    "processor_container_support.py",
    "processor_container_evidence.py",
}


def _require(condition: object, reason: str) -> None:
    if not condition:
        raise RuntimeError(f"recovery_held reason={reason}")


def _read_regular(path: Path) -> bytes:
    _require(path.is_absolute() and ".." not in path.parts, "absolute_path")
    _require(all(not parent.is_symlink() for parent in (path, *path.parents)), "source_symlink")
    expected = path.lstat()
    _require(stat.S_ISREG(expected.st_mode) and expected.st_size <= 8388608, "source_type_size")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        actual = os.fstat(fd)
        _require(
            (actual.st_dev, actual.st_ino) == (expected.st_dev, expected.st_ino), "source_race"
        )
        with os.fdopen(fd, "rb", closefd=False) as stream:
            return stream.read(8388609)
    finally:
        os.close(fd)


def verified_authority(path: Path, expected_sha: str) -> bytes:
    """Returns: bytes da autoridade após conferir o digest fornecido pelo operador."""
    _require(re.fullmatch(r"[0-9a-f]{64}", expected_sha), "authority_digest_format")
    raw = _read_regular(path)
    _require(hashlib.sha256(raw).hexdigest() == expected_sha, "authority_digest")
    return raw


def _origin(name: str, path: Path) -> None:
    module = sys.modules.get(name)
    if module is None:
        return
    spec = getattr(module, "__spec__", None)
    _require(getattr(module, "__file__", None) == str(path), "foreign_cached_file")
    _require(spec is not None and spec.origin == str(path), "foreign_cached_origin")


def _bootstrap(raw: bytes) -> None:
    authority = json.loads(raw)
    _require(isinstance(authority, dict), "authority_object")
    frozen = authority.get("frozen_files")
    _require(isinstance(frozen, dict) and set(frozen) == ACCEPTED_FILES, "frozen_files")
    root = Path(__file__).parent
    pins = {**frozen, **HELPER_SHA256}
    for filename, expected in pins.items():
        _require(
            isinstance(expected, str) and re.fullmatch(r"[0-9a-f]{64}", expected),
            "source_digest_format",
        )
        actual = hashlib.sha256(_read_regular(root / filename)).hexdigest()
        _require(actual == expected, f"source_digest_{filename}")
        if filename != "r4_controller.py":
            _origin(Path(filename).stem, root / filename)
    sys.path.insert(0, str(root))
    try:
        for filename in HELPER_SHA256:
            importlib.import_module(Path(filename).stem)
        for filename in pins:
            if filename != "r4_controller.py":
                _origin(Path(filename).stem, root / filename)
    finally:
        sys.path.pop(0)


def run(mode: str, authority: Authority, output: Path) -> dict[str, Any]:
    """Returns: fechamento comprovado ou exceção conservadora para entrada inválida."""
    from r4_controller_journal import DurableLog
    from r4_controller_state import Budget, RecoveryState, load_inputs, require

    inputs = load_inputs(authority)
    budget = Budget(json.loads(json.dumps(authority.raw["accounting"])))
    with DurableLog(output, authority, budget) as log:
        log.load()
        state = RecoveryState(authority, budget, log.bind(inputs))
        require(budget.remaining() > 0, "runtime_exhausted")
        try:
            return _run_phase(mode, state, log)
        except (
            OSError,
            RuntimeError,
            ValueError,
            UnicodeError,
            subprocess.TimeoutExpired,
        ) as error:
            outcome = state.facts.get("child_outcome")
            if not outcome:
                raise
            return {
                "status": "HELD",
                "reason": "child_" + outcome["kind"],
                "error": outcome["error"],
                "child_outcome": outcome,
                "recovery_error": {"reason": str(error), "error": repr(error)},
            }


def _run_phase(mode: str, state: RecoveryState, log: DurableLog) -> dict[str, Any]:
    from r4_controller_process import stop, supervise
    from r4_controller_recovery import recover
    from r4_controller_state import require

    details = supervise(state, log) if mode == "supervise" else {}
    stop(state, log)
    require(state.budget.remaining() > 0, "runtime_exhausted")
    result = recover(state, log)
    stop(state, log)
    require(state.budget.remaining() > 0, "runtime_exhausted")
    outcome = state.facts.get("child_outcome")
    log.append("held" if outcome else "closed", {"child_outcome": outcome} if outcome else {})
    log.checkpoint(state.facts)
    require(state.budget.remaining() > 0, "runtime_exhausted")
    result = {**result, **details, "process_stop": state.facts["process_stop"]}
    if outcome:
        return {
            "status": "HELD",
            "reason": "child_" + outcome["kind"],
            "error": outcome["error"],
            "child_outcome": outcome,
            "recovery": result,
        }
    return result


def _worker_authority(path: Path) -> tuple[bytes, Path]:
    raw = _read_regular(path)
    value = json.loads(raw)
    _require(isinstance(value, dict) and isinstance(value.get("paths"), dict), "worker_authority")
    output_value = value["paths"].get("supervisor", str(path.parent / "supervisor"))
    _require(isinstance(output_value, str), "worker_output_type")
    output = Path(output_value)
    _require(output.is_relative_to(path.parent), "worker_output")
    checkpoint = json.loads(_read_regular(output / "checkpoint.json"))
    _require(isinstance(checkpoint, dict), "worker_checkpoint")
    binding = checkpoint.get("binding")
    _require(isinstance(binding, dict), "worker_binding")
    expected = binding.get("authority_sha256")
    _require(isinstance(expected, str), "worker_digest")
    return verified_authority(path, expected), output


def _arguments(arguments: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Controlador externo de recuperação R4")
    modes = parser.add_subparsers(dest="mode", required=True)
    for mode in ("supervise", "recover", "probe-worker"):
        command = modes.add_parser(mode)
        command.add_argument("--authority", required=True)
        if mode != "probe-worker":
            command.add_argument("--sha256", required=True)
            command.add_argument("--output", required=True)
    return parser.parse_args(arguments)


def main(arguments: list[str] | None = None) -> dict[str, Any]:
    """Returns: resultado público CLOSED ou HELD sem renovar autoridade ou conta."""
    args = _arguments(arguments)
    try:
        path = Path(args.authority)
        if args.mode == "probe-worker":
            raw, output = _worker_authority(path)
        else:
            raw, output = verified_authority(path, args.sha256), Path(args.output)
        _bootstrap(raw)
        from r4_controller_process import worker
        from r4_controller_state import load_authority

        authority = load_authority(raw, path, output)
        if args.mode == "probe-worker":
            worker(authority, output)
            raise RuntimeError("recovery_held reason=exec_returned")
        return run(args.mode, authority, output)
    except (OSError, RuntimeError, ValueError, UnicodeError, subprocess.TimeoutExpired) as error:
        return {"status": "HELD", "reason": str(error), "error": repr(error)}


if __name__ == "__main__":
    result = main()
    sys.stdout.write(json.dumps(result) + "\n")
    raise SystemExit(0 if result.get("status") == "CLOSED" else 2)
