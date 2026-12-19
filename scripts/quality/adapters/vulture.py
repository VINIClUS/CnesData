"""Converte o código não usado do vulture em chaves de ratchet, com whitelist de framework."""

from __future__ import annotations

import ast
import logging
import runpy
import sys
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, cast

from vulture import Vulture
from vulture.utils import ExitCode

from scripts.quality.check_limits import MODULE_SYMBOL, stdin_paths, symbol_at

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Sequence

    from vulture.core import Item

logger = logging.getLogger("vulture_adapter")

_EXIT_OK = 0
_EXIT_CONFIG = 2
_DEFINITIONS = frozenset({"class", "function", "method", "property"})
_UNREACHABLE = "unreachable_code"
_CAST = "cast"
_WHITELIST_KEYS = (
    "FRAMEWORK_DECORATORS",
    "PYDANTIC_BASES",
    "PROTOCOL_BASES",
    "RUNTIME_HOOKS",
    "EXTERNAL_ENTRYPOINTS",
)


@dataclass(frozen=True)
class Whitelist:
    framework_decorators: tuple[str, ...]
    pydantic_bases: tuple[str, ...]
    protocol_bases: tuple[str, ...]
    runtime_hooks: tuple[str, ...]
    external_entrypoints: tuple[str, ...]


@dataclass(frozen=True)
class _Classes:
    pydantic: frozenset[str]
    protocol: frozenset[str]


def load_whitelist(path: Path) -> Whitelist:
    """Args: módulo Python com uma tupla de strings por chave de `_WHITELIST_KEYS`.
    Returns: whitelist carregada.
    Raises: ValueError se falta chave ou o valor não é tupla de strings.
    """
    data = runpy.run_path(str(path))
    values: list[tuple[str, ...]] = []
    for key in _WHITELIST_KEYS:
        value = data.get(key)
        if not isinstance(value, tuple) or not all(isinstance(item, str) for item in value):
            raise ValueError(f"vulture_whitelist_invalid path={path} key={key}")
        values.append(cast("tuple[str, ...]", value))
    return Whitelist(*values)


def _base_names(node: ast.ClassDef) -> Iterator[str]:
    for base in node.bases:
        target = base.value if isinstance(base, ast.Subscript) else base
        if isinstance(target, ast.Name):
            yield target.id
        elif isinstance(target, ast.Attribute):
            yield target.attr


def _class_scopes(node: ast.AST, prefix: str = "") -> Iterator[tuple[str, ast.ClassDef]]:
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            qualname = f"{prefix}{child.name}"
            if isinstance(child, ast.ClassDef):
                yield qualname, child
            yield from _class_scopes(child, f"{qualname}.")
        else:
            yield from _class_scopes(child, prefix)


def _is_pydantic(name: str, bases: dict[str, set[str]], roots: frozenset[str]) -> bool:
    seen: set[str] = set()
    pending = [name]
    while pending:
        current = pending.pop()
        if current in roots:
            return True
        if current not in seen:
            seen.add(current)
            pending.extend(bases.get(current, ()))
    return False


def _classes(trees: dict[str, ast.Module], whitelist: Whitelist) -> dict[str, _Classes]:
    scopes = {path: list(_class_scopes(tree)) for path, tree in trees.items()}
    bases: dict[str, set[str]] = {}
    for found in scopes.values():
        for _qualname, node in found:
            bases.setdefault(node.name, set()).update(_base_names(node))
    pydantic = frozenset(whitelist.pydantic_bases)
    protocol = frozenset(whitelist.protocol_bases)
    return {
        path: _Classes(
            frozenset(q for q, n in found if _is_pydantic(n.name, bases, pydantic)),
            frozenset(q for q, n in found if protocol & set(_base_names(n))),
        )
        for path, found in scopes.items()
    }


def _string_names(tree: ast.Module) -> Iterator[str]:
    for node in ast.walk(tree):
        texts: list[ast.expr] = []
        if isinstance(node, ast.Call) and node.args:
            func = node.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
            texts = [node.args[0]] if name == _CAST else []
        elif isinstance(node, ast.arg | ast.AnnAssign) and node.annotation is not None:
            texts = [node.annotation]
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.returns:
            texts = [node.returns]
        for text in texts:
            if isinstance(text, ast.Constant) and isinstance(text.value, str):
                yield from _names_in(text.value)


def _bound_names(tree: ast.Module) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom):
            yield from (alias.asname or alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            yield node.name
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            yield node.id


def _string_usages(tree: ast.Module) -> set[str]:
    return set(_string_names(tree)) & set(_bound_names(tree))


def _names_in(expression: str) -> Iterator[str]:
    try:
        parsed = ast.parse(expression, mode="eval")
    except SyntaxError:
        return
    for node in ast.walk(parsed):
        if isinstance(node, ast.Name):
            yield node.id
        elif isinstance(node, ast.Attribute):
            yield node.attr


def _qualname(source: str, item: Item) -> str:
    scope = symbol_at(source, item.first_lineno)
    if item.typ == _UNREACHABLE:
        return scope
    if item.typ in _DEFINITIONS and scope.rsplit(".", 1)[-1] == item.name:
        return scope
    return item.name if scope == MODULE_SYMBOL else f"{scope}.{item.name}"


def _framework_member(qualname: str, typ: str, classes: _Classes) -> bool:
    parts = qualname.split(".")
    owners = {".".join(parts[:end]) for end in range(1, len(parts))}
    if owners & classes.protocol:
        return True
    return typ == "variable" and ".".join(parts[:-1]) in classes.pydantic


def _rule(typ: str) -> str:
    return "unreachable-code" if typ == _UNREACHABLE else f"unused-{typ}"


def _scan(
    root: Path, paths: Sequence[str], ignore_names: Iterable[str], whitelist: Whitelist
) -> list[Item]:
    scanner = Vulture(
        ignore_names=sorted(ignore_names),
        ignore_decorators=list(whitelist.framework_decorators),
    )
    scanner.scavenge([str(root / path) for path in paths])
    if scanner.exit_code == ExitCode.InvalidInput:
        raise SyntaxError("vulture_invalid_input")
    return scanner.get_unused_code()


def keys(paths: Sequence[str], root: Path, whitelist: Whitelist) -> list[str]:
    """Args: caminhos relativos a `root` (os scaneados); whitelist de framework e runtime.
    Returns: chaves `path::unused-<tipo>::qualname` ordenadas.
    Raises: SyntaxError se algum arquivo não compila.
    """
    sources = {PurePath(p).as_posix(): (root / p).read_text(encoding="utf-8") for p in paths}
    trees = {path: ast.parse(source, path) for path, source in sources.items()}
    strings = {name for tree in trees.values() for name in _string_usages(tree)}
    ignored = {*strings, *whitelist.runtime_hooks, *whitelist.external_entrypoints}
    classes = _classes(trees, whitelist)
    found: list[str] = []
    for item in _scan(root, list(sources), ignored, whitelist):
        path = Path(item.filename).resolve().relative_to(root.resolve()).as_posix()
        qualname = _qualname(sources[path], item)
        if not _framework_member(qualname, item.typ, classes[path]):
            found.append(f"{path}::{_rule(item.typ)}::{qualname}")
    return sorted(found)


def main(argv: Sequence[str] | None = None) -> int:
    """Args: caminho da whitelist; caminhos (NUL) a scanear vêm da entrada padrão.
    Returns: 0 com as chaves no stdout, 2 se a whitelist é inválida ou um arquivo não compila.
    """
    args = sys.argv[1:] if argv is None else argv
    try:
        whitelist = load_whitelist(Path(args[0]))
        found = keys(stdin_paths(), Path.cwd(), whitelist)
    except (SyntaxError, ValueError) as exc:
        logger.error("vulture_adapter_error %s", exc)
        return _EXIT_CONFIG
    sys.stdout.write("".join(f"{key}\n" for key in found))
    return _EXIT_OK


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
