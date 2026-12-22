"""Limites de arquivo e corpo de função que o ruff não cobre, como chaves de ratchet."""

from __future__ import annotations

import ast
import logging
import sys
from pathlib import Path

from scripts.quality.symbols import scopes, stdin_paths

logger = logging.getLogger("check_limits")

MAX_BODY_LINES = 50
MAX_FILE_LINES = 500


def violations(path: str, source: str) -> list[str]:
    """Args: caminho relativo e código-fonte de um arquivo Python.
    Returns: chaves `path::limite::qualname` ordenadas, uma por linha acima do limite.
    Raises: SyntaxError se o código não compila.
    """
    keys = [f"{path}::file-length::file"] * (len(source.splitlines()) - MAX_FILE_LINES)
    for qualname, node in scopes(ast.parse(source, path)):
        if not isinstance(node, ast.ClassDef):
            body = (node.end_lineno or node.body[-1].lineno) - node.body[0].lineno + 1
            keys += [f"{path}::function-body::{qualname}"] * (body - MAX_BODY_LINES)
    return sorted(keys)


def main() -> int:
    """Returns: 0 com as chaves dos caminhos do stdin no stdout, 2 se algum não compila."""
    keys: list[str] = []
    for path in stdin_paths():
        try:
            keys += violations(path, Path(path).read_text(encoding="utf-8"))
        except SyntaxError as exc:
            logger.error("limits_parse_error path=%s line=%s", path, exc.lineno)
            return 2
    sys.stdout.write("".join(f"{key}\n" for key in sorted(keys)))
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
