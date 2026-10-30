"""Medições executadas exclusivamente pelo Python da imagem instalada."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import logging
import os
import platform
import pwd
import stat
import subprocess
import sys
import tempfile
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable


def _emit(kind: str, value: dict[str, Any]) -> None:
    sys.stdout.write(f"CNES_R4_{kind}=" + json.dumps(value, sort_keys=True) + "\n")
    sys.stdout.flush()


def _inventory() -> dict[str, Any]:
    packages = subprocess.run(
        ["/usr/bin/dpkg-query", "-W", "-f=${Package}\t${Version}\t${Architecture}\n"],
        check=True,
        capture_output=True,
        text=True,
        timeout=5,
        env={"PATH": "/usr/bin:/bin"},
    )
    distributions = sorted(
        (distribution.metadata["Name"], distribution.version)
        for distribution in importlib.metadata.distributions()
    )
    return {
        "python": distributions,
        "os": sorted(packages.stdout.splitlines()),
        "platform": {
            "python": sys.version,
            "machine": platform.machine(),
            "os_release": Path("/etc/os-release").read_text(),
        },
    }


def _measure(operation: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    try:
        return {"ok": True, **operation()}
    except OSError as error:
        return {"ok": False, "errno": error.errno, "error": type(error).__name__}


def _temporary(directory: str | None) -> dict[str, Any]:
    selected = tempfile.gettempdir() if directory is None else directory
    with tempfile.TemporaryFile("w+b", dir=directory) as stream:
        descriptor = stream.fileno()
        location = os.readlink(f"/proc/self/fd/{descriptor}")
        stream.write(b"cnes-r4-temporary")
        stream.seek(0)
        roundtrip = stream.read() == b"cnes-r4-temporary"
        unlinked = os.fstat(descriptor).st_nlink == 0
    return {
        "directory": selected,
        "fd_path": location,
        "roundtrip": roundtrip,
        "unlinked": unlinked,
        "closed": stream.closed,
    }


def _roundtrip(path: Path) -> dict[str, Any]:
    try:
        path.write_bytes(b"cnes-r4-write")
        matches = path.read_bytes() == b"cnes-r4-write"
    finally:
        path.unlink(missing_ok=True)
    return {"roundtrip": matches, "removed": not path.exists()}


def _data(token: str) -> dict[str, Any]:
    sentinel = Path("/data/.cnes-r4-persistence")
    previous = sentinel.read_text() if sentinel.exists() else None
    if previous is None:
        sentinel.write_text(token)
    return {
        **_roundtrip(Path(f"/data/.cnes-r4-scratch-{token}")),
        "previous": previous,
        "sentinel": sentinel.read_text(),
    }


def _logging(entrypoint: Callable[[], Any], token: str) -> dict[str, Any]:
    marker = f"r4_run_token={token}"
    path = Path("/logs/cnes_exporter.log")
    previous = marker in path.read_text() if path.exists() else False
    code = asyncio.run(entrypoint())
    handlers = [
        handler
        for handler in logging.getLogger().handlers
        if isinstance(handler, RotatingFileHandler)
    ]
    logging.getLogger("cnes.r4").info("r4_run_token=%s", token)
    for handler in handlers:
        handler.flush()
    contents = path.read_text()
    details = [
        {
            "path": handler.baseFilename,
            "max_bytes": handler.maxBytes,
            "backups": handler.backupCount,
        }
        for handler in handlers
    ]
    logging.shutdown()
    return {
        "returncode": code,
        "profile_rejected": "profile_required profile=legacy" in contents,
        "marker": marker in contents,
        "previous": previous,
        "handlers": details,
        "file_uid": path.stat().st_uid,
    }


def _path_metadata(path: str) -> dict[str, Any]:
    observed = Path(path).stat()
    return {
        "uid": observed.st_uid,
        "gid": observed.st_gid,
        "mode": f"{stat.S_IMODE(observed.st_mode):04o}",
    }


def _root(installed: str, token: str) -> dict[str, Any]:
    mounts = [row.split() for row in Path("/proc/self/mountinfo").read_text().splitlines()]
    root_mounts = [row for row in mounts if row[4] == "/"]
    if len(root_mounts) != 1:
        raise RuntimeError("setup_error reason=root_mount_ambiguous")
    return {
        "mount_options": root_mounts[0][5].split(","),
        "statvfs_readonly": bool(os.statvfs("/").f_flag & os.ST_RDONLY),
        "outside": [
            _measure(lambda: _roundtrip(Path(f"/.cnes-r4-{token}"))),
            _measure(lambda: _roundtrip(Path(installed).parent / f".cnes-r4-{token}")),
        ],
    }


def main() -> None:
    """Emite inventário e medições; falhas de configuração propagam."""
    _emit("INVENTORY", _inventory())
    from cnes_infra import config
    from data_processor import main as processor

    token = os.environ["CNES_R4_RUN_TOKEN"]
    account = pwd.getpwnam("app")
    installed = str(processor.__file__)
    result = {
        "schema_version": "cnesdata.r4.probe.v1",
        "token": token,
        "identity": {
            "uid": os.geteuid(),
            "gid": os.getegid(),
            "name": pwd.getpwuid(os.geteuid()).pw_name,
            "app_uid": account.pw_uid,
            "app_gid": account.pw_gid,
        },
        "installed": installed,
        "log_file": str(config.LOG_FILE),
        "paths": {path: _path_metadata(path) for path in ("/tmp", "/logs", "/data")},  # noqa: S108
        "root": _root(installed, token),
        "temporary": _measure(lambda: _temporary(None)),
        "temporary_explicit": _measure(lambda: _temporary("/tmp")),  # noqa: S108
        "logging": _measure(lambda: _logging(processor.main, token)),
        "data": _measure(lambda: _data(token)),
    }
    _emit("RESULT", result)


if __name__ == "__main__":
    main()
