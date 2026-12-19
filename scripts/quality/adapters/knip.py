"""Converte o relatório JSON do knip (issues e supressões) em chaves de ratchet."""

from __future__ import annotations

import json
import re
import sys
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

_ROW_FIELDS = frozenset({"file", "owners"})
_FILES = "files"
_SUPPRESSED = "suppressed-"
_CAMEL = re.compile(r"(?<!^)(?=[A-Z])")

type _Row = dict[str, object]


def _symbol(issue: object) -> str:
    if isinstance(issue, list):
        return "+".join(_symbol(part) for part in cast("list[object]", issue))
    return str(cast("dict[str, object]", issue)["name"])


def _row_keys(row: _Row, prefix: str, marker: str) -> Iterator[str]:
    path = f"{prefix}/{row['file']}"
    for field, issues in row.items():
        if field in _ROW_FIELDS or not isinstance(issues, list):
            continue
        rule = f"{marker}{_CAMEL.sub('-', field).lower()}"
        for issue in cast("list[object]", issues):
            symbol = "file" if field == _FILES else _symbol(issue)
            yield f"{path}::{rule}::{symbol}"


def keys(report: str, prefix: str) -> list[str]:
    """Args: saída de `knip --reporter json`; caminho do app relativo à raiz do repo.
    Returns: chaves `path::tipo::símbolo` ordenadas; supressões viram `suppressed-<tipo>`.
    """
    data = cast("dict[str, list[_Row]]", json.loads(report))
    found = [key for row in data["issues"] for key in _row_keys(row, prefix, "")]
    for row in data.get("suppressed", []):
        found.extend(_row_keys(row, prefix, _SUPPRESSED))
    return sorted(found)


def main(argv: Sequence[str] | None = None) -> int:
    """Args: caminho do app; o relatório JSON vem da entrada padrão.
    Returns: 0 com as chaves no stdout.
    """
    args = sys.argv[1:] if argv is None else argv
    sys.stdout.write("".join(f"{key}\n" for key in keys(sys.stdin.read(), args[0])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
