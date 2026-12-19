"""Converte o código não usado do vulture em chaves de ratchet, com whitelist de framework."""

from __future__ import annotations

import ast
import logging
import re
import runpy
import sys
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, cast

from vulture import Vulture, noqa
from vulture.core import ERROR_CODES
from vulture.utils import ExitCode

from scripts.quality.adapters.framework_facts import Facts, Roots, facts
from scripts.quality.check_limits import MODULE_SYMBOL, stdin_paths, symbol_at

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping, Sequence

    from vulture.core import Item

logger = logging.getLogger("vulture_adapter")

_EXIT_OK = 0
_EXIT_CONFIG = 2
_DEFINITIONS = frozenset({"class", "function", "method", "property"})
_UNREACHABLE = "unreachable_code"
_CAST = "cast"
_GATED = re.compile(r"(?:apps|packages)/[^/]+/src/")
_NOQA = re.compile(r"# noqa", re.IGNORECASE)
_NOQA_OFF = "# ----"
_WHITELIST_KEYS = (
    "FRAMEWORK_DECORATORS",
    "ROUTE_FACTORIES",
    "PROTOCOL_BASES",
    "FIELD_CLASS_BASES",
    "FIELD_CLASS_DECORATORS",
    "RUNTIME_HOOKS",
)


@dataclass(frozen=True)
class Whitelist:
    framework_decorators: tuple[str, ...]
    route_factories: tuple[str, ...]
    protocol_bases: tuple[str, ...]
    field_class_bases: tuple[str, ...]
    field_class_decorators: tuple[str, ...]
    runtime_hooks: tuple[str, ...]

    def roots(self) -> Roots:
        """Returns: os nomes qualificados que o resolvedor de framework compara."""
        return Roots(
            frozenset(self.route_factories),
            frozenset(self.protocol_bases),
            frozenset(self.field_class_bases),
            frozenset(self.field_class_decorators),
        )


class _NoqaBlindVulture(Vulture):
    def scan(self, code: str, filename: str | Path = "") -> None:
        super().scan(_NOQA.sub(_NOQA_OFF, code), filename=str(filename))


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


def _framework_member(qualname: str, typ: str, found: Facts) -> bool:
    parts = qualname.split(".")
    owners = {".".join(parts[:end]) for end in range(1, len(parts))}
    if owners & found.protocols or qualname in found.routes:
        return True
    return typ == "variable" and ".".join(parts[:-1]) in found.field_classes


def _rule(item: Item, source: str) -> str:
    rule = "unreachable-code" if item.typ == _UNREACHABLE else f"unused-{item.typ}"
    honored = noqa.parse_noqa(source.splitlines())
    if noqa.ignore_line(honored, item.first_lineno, ERROR_CODES[item.typ]):
        return f"suppressed-{rule}"
    return rule


def _scan(
    root: Path, paths: Sequence[str], ignore_names: Iterable[str], whitelist: Whitelist
) -> list[Item]:
    scanner = _NoqaBlindVulture(
        ignore_names=sorted(ignore_names),
        ignore_decorators=list(whitelist.framework_decorators),
    )
    scanner.scavenge([str(root / path) for path in paths])
    if scanner.exit_code == ExitCode.InvalidInput:
        raise SyntaxError("vulture_invalid_input")
    return scanner.get_unused_code()


def _key(item: Item, root: Path, sources: Mapping[str, str], found: Mapping[str, Facts]) -> str:
    path = Path(item.filename).resolve().relative_to(root.resolve()).as_posix()
    if not _GATED.match(path):
        return ""
    qualname = _qualname(sources[path], item)
    if _framework_member(qualname, item.typ, found[path]):
        return ""
    return f"{path}::{_rule(item, sources[path])}::{qualname}"


def keys(paths: Sequence[str], root: Path, whitelist: Whitelist) -> list[str]:
    """Args: caminhos relativos a `root` (todos contam como uso); whitelist de framework.
    Returns: chaves `path::<regra>::qualname` ordenadas, só de `apps/*/src` e `packages/*/src`.
    Raises: SyntaxError se algum arquivo não compila.
    """
    sources = {PurePath(p).as_posix(): (root / p).read_text(encoding="utf-8") for p in paths}
    trees = {path: ast.parse(source, path) for path, source in sources.items()}
    strings = {name for tree in trees.values() for name in _string_usages(tree)}
    found = facts(trees, whitelist.roots())
    scanned = _scan(root, list(sources), {*strings, *whitelist.runtime_hooks}, whitelist)
    return sorted(key for item in scanned if (key := _key(item, root, sources, found)))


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
