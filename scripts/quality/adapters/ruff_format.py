"""Converte a saída de `ruff format --check` em chaves de ratchet por arquivo."""

from __future__ import annotations

import sys
from pathlib import PurePath

_PREFIX = "Would reformat: "


def keys(output: str) -> list[str]:
    """Args: saída combinada de `ruff format --check`.
    Returns: chaves `path::ruff-format::file` ordenadas.
    """
    paths = (line.removeprefix(_PREFIX) for line in output.splitlines() if line.startswith(_PREFIX))
    return sorted(f"{PurePath(path).as_posix()}::ruff-format::file" for path in paths)


if __name__ == "__main__":
    sys.stdout.write("".join(f"{key}\n" for key in keys(sys.stdin.read())))
