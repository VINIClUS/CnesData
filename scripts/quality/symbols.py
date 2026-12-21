"""Escopos Python por qualname e caminhos vindos da entrada padrão, comuns aos adapters."""

from __future__ import annotations

import ast
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

MODULE_SYMBOL = "<module>"

type FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef
type ScopeNode = FunctionNode | ast.ClassDef


def scopes(node: ast.AST, prefix: str = "") -> Iterator[tuple[str, ScopeNode]]:
    """Returns: (qualname, nó) de cada função e classe, do mais externo ao mais interno."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            qualname = f"{prefix}{child.name}"
            yield qualname, child
            yield from scopes(child, f"{qualname}.")
        else:
            yield from scopes(child, prefix)


def symbol_at(source: str, line: int) -> str:
    """Args: código-fonte e linha 1-based.
    Returns: qualname do escopo mais interno que contém a linha, ou `<module>`.
    """
    symbol = MODULE_SYMBOL
    for qualname, node in scopes(ast.parse(source)):
        if node.lineno <= line <= (node.end_lineno or node.lineno):
            symbol = qualname
    return symbol


def stdin_paths() -> list[str]:
    """Returns: caminhos existentes lidos da entrada padrão, separados por NUL."""
    listed = map(os.fsdecode, sys.stdin.buffer.read().split(b"\0"))
    return [path for path in listed if path and Path(path).is_file()]
