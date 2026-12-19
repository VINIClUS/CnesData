"""Aplica os hard limits do CLAUDE.md por AST e emite chaves de ratchet."""

from __future__ import annotations

import ast
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

logger = logging.getLogger("check_limits")

MAX_BODY_LINES = 50
MAX_FILE_LINES = 500
MAX_PARAMETERS = 4
MAX_NESTING = 3
MODULE_SYMBOL = "<module>"

_EXIT_OK = 0
_EXIT_CONFIG = 2
_OVERLOAD = "overload"
_OVERRIDE = "override"
_OVERRIDE_MODULES = frozenset({"typing", "typing_extensions"})
_BLOCKS = (
    ast.If,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.With,
    ast.AsyncWith,
    ast.Try,
    ast.TryStar,
    ast.Match,
)

type FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef
type ScopeNode = FunctionNode | ast.ClassDef
type Block = (
    ast.If
    | ast.For
    | ast.AsyncFor
    | ast.While
    | ast.With
    | ast.AsyncWith
    | ast.Try
    | ast.TryStar
    | ast.Match
)


@dataclass(frozen=True, slots=True)
class _Scope:
    qualname: str
    node: ScopeNode
    in_class: bool


@dataclass(frozen=True, slots=True)
class _Overrides:
    names: frozenset[str]
    modules: frozenset[str]

    def matches(self, decorator: ast.expr) -> bool:
        if isinstance(decorator, ast.Name):
            return decorator.id in self.names
        return (
            isinstance(decorator, ast.Attribute)
            and decorator.attr == _OVERRIDE
            and isinstance(decorator.value, ast.Name)
            and decorator.value.id in self.modules
        )


def _overrides(tree: ast.Module) -> _Overrides:
    names: set[str] = set()
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module in _OVERRIDE_MODULES:
            names.update(
                alias.asname or _OVERRIDE for alias in node.names if alias.name == _OVERRIDE
            )
        elif isinstance(node, ast.Import):
            modules.update(
                alias.asname or alias.name
                for alias in node.names
                if alias.name in _OVERRIDE_MODULES
            )
    return _Overrides(frozenset(names), frozenset(modules))


def _scopes(node: ast.AST, prefix: str = "", in_class: bool = False) -> Iterator[_Scope]:
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            qualname = f"{prefix}{child.name}"
            yield _Scope(qualname, child, in_class)
            yield from _scopes(child, f"{qualname}.", isinstance(child, ast.ClassDef))
        else:
            yield from _scopes(child, prefix, in_class)


def _body_lines(function: FunctionNode) -> int:
    end = function.end_lineno or function.body[-1].lineno
    return end - function.body[0].lineno + 1


def _decorator_names(function: FunctionNode) -> set[str]:
    names: set[str] = set()
    for decorator in function.decorator_list:
        target = decorator.func if isinstance(decorator, ast.Call) else decorator
        if isinstance(target, ast.Name):
            names.add(target.id)
        elif isinstance(target, ast.Attribute):
            names.add(target.attr)
    return names


def _parameters(function: FunctionNode, in_class: bool, overrides: _Overrides) -> int:
    decorators = _decorator_names(function)
    overridden = in_class and any(map(overrides.matches, function.decorator_list))
    if _OVERLOAD in decorators or overridden:
        return 0
    arguments = function.args
    named = (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs)
    is_bound = in_class and "staticmethod" not in decorators
    return len(named) - 1 if is_bound else len(named)


def _elif(block: Block) -> ast.If | None:
    if not isinstance(block, ast.If) or len(block.orelse) != 1:
        return None
    branch = block.orelse[0]
    if isinstance(branch, ast.If) and branch.col_offset == block.col_offset:
        return branch
    return None


def _bodies(block: Block) -> list[list[ast.stmt]]:
    match block:
        case ast.Try() | ast.TryStar():
            handlers = [handler.body for handler in block.handlers]
            return [block.body, *handlers, block.orelse, block.finalbody]
        case ast.Match():
            return [case.body for case in block.cases]
        case ast.With() | ast.AsyncWith():
            return [block.body]
        case ast.If() if _elif(block) is not None:
            return [block.body]
        case _:
            return [block.body, block.orelse]


def _block_depth(block: Block, depth: int) -> int:
    deepest = max(_depth(body, depth) for body in _bodies(block))
    branch = _elif(block)
    return deepest if branch is None else max(deepest, _block_depth(branch, depth))


def _depth(statements: list[ast.stmt], depth: int) -> int:
    blocks = [statement for statement in statements if isinstance(statement, _BLOCKS)]
    return max((_block_depth(block, depth + 1) for block in blocks), default=depth)


def _excess(key: str, value: int, limit: int) -> list[str]:
    return [key] * max(0, value - limit)


def _function_keys(path: str, scope: _Scope, overrides: _Overrides) -> Iterator[str]:
    node = scope.node
    if isinstance(node, ast.ClassDef):
        return
    key = f"{path}::{{}}::{scope.qualname}"
    yield from _excess(key.format("function-body"), _body_lines(node), MAX_BODY_LINES)
    parameters = _parameters(node, scope.in_class, overrides)
    yield from _excess(key.format("parameters"), parameters, MAX_PARAMETERS)
    yield from _excess(key.format("nesting"), _depth(node.body, 0), MAX_NESTING)


def violations(path: str, source: str) -> list[str]:
    """Args: caminho relativo e código-fonte de um arquivo Python.
    Returns: chaves `path::limite::qualname` ordenadas, uma por unidade acima do limite.
    Raises: SyntaxError se o código não compila.
    """
    file_lines = len(source.splitlines())
    keys = _excess(f"{path}::file-length::file", file_lines, MAX_FILE_LINES)
    tree = ast.parse(source, path)
    overrides = _overrides(tree)
    for scope in _scopes(tree):
        keys.extend(_function_keys(path, scope, overrides))
    return sorted(keys)


def symbol_at(source: str, line: int) -> str:
    """Args: código-fonte e linha 1-based.
    Returns: qualname do escopo mais interno que contém a linha, ou `<module>`.
    """
    symbol = MODULE_SYMBOL
    for scope in _scopes(ast.parse(source)):
        end = scope.node.end_lineno or scope.node.lineno
        if scope.node.lineno <= line <= end:
            symbol = scope.qualname
    return symbol


def stdin_paths() -> list[str]:
    """Returns: caminhos existentes lidos da entrada padrão, separados por NUL."""
    listed = map(os.fsdecode, sys.stdin.buffer.read().split(b"\0"))
    return [path for path in listed if path and Path(path).is_file()]


def _paths(argv: Sequence[str]) -> list[str]:
    if not argv:
        return stdin_paths()
    return [path for path in argv if Path(path).is_file()]


def main(argv: Sequence[str] | None = None) -> int:
    """Args: caminhos dos arquivos (vazio lê da entrada padrão, separados por NUL).
    Returns: 0 com as chaves no stdout, 2 se algum arquivo não compila.
    """
    keys: list[str] = []
    for path in _paths(sys.argv[1:] if argv is None else argv):
        try:
            source = Path(path).read_text(encoding="utf-8")
            keys.extend(violations(PurePath(path).as_posix(), source))
        except SyntaxError as exc:
            logger.error("limits_parse_error path=%s line=%s", path, exc.lineno)
            return _EXIT_CONFIG
    sys.stdout.write("".join(f"{key}\n" for key in sorted(keys)))
    return _EXIT_OK


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
