"""Classes e rotas de framework por arquivo, com nomes resolvidos pelo import ou pelo módulo."""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import PurePath
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from scripts.quality.check_limits import ScopeNode

_SRC = "src"
_PACKAGE_INIT = "__init__"
_MAX_HOPS = 32


@dataclass(frozen=True)
class Roots:
    """Nomes qualificados (ex.: `pydantic.BaseModel`) que marcam classe ou rota de framework."""

    route_factories: frozenset[str]
    protocol_bases: frozenset[str]
    field_class_bases: frozenset[str]
    field_class_decorators: frozenset[str]


@dataclass(frozen=True)
class Facts:
    """Qualnames de um arquivo que o framework usa sem referência por nome."""

    protocols: frozenset[str]
    field_classes: frozenset[str]
    routes: frozenset[str]


@dataclass(frozen=True)
class _Module:
    name: str
    tree: ast.Module
    imports: dict[str, str]
    scopes: tuple[tuple[str, ScopeNode], ...]
    classes: frozenset[str]
    local: dict[str, str]


@dataclass(frozen=True)
class _Index:
    modules: dict[str, _Module]
    bases: dict[str, tuple[str, ...]]
    routers: frozenset[str]
    roots: Roots


def _module_names(path: str) -> tuple[str, str]:
    parts = list(PurePath(path).with_suffix("").parts)
    if _SRC in parts:
        parts = parts[parts.index(_SRC) + 1 :]
    is_package = parts[-1] == _PACKAGE_INIT
    if is_package:
        parts.pop()
    name = ".".join(parts)
    return name, name if is_package else ".".join(parts[:-1])


def _origin(node: ast.ImportFrom, package: str) -> str:
    if not node.level:
        return node.module or ""
    parts = package.split(".") if package else []
    base = parts[: len(parts) - node.level + 1]
    return ".".join([*base, *([node.module] if node.module else [])])


def _bindings(node: ast.Import | ast.ImportFrom, package: str) -> Iterator[tuple[str, str]]:
    if isinstance(node, ast.ImportFrom):
        origin = _origin(node, package)
        yield from ((alias.asname or alias.name, f"{origin}.{alias.name}") for alias in node.names)
        return
    for alias in node.names:
        head = alias.name.split(".")[0]
        yield (alias.asname, alias.name) if alias.asname else (head, head)


def _scopes(node: ast.AST, prefix: str = "") -> Iterator[tuple[str, ScopeNode]]:
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            qualname = f"{prefix}{child.name}"
            yield qualname, child
            yield from _scopes(child, f"{qualname}.")
        else:
            yield from _scopes(child, prefix)


def _module(path: str, tree: ast.Module) -> _Module:
    name, package = _module_names(path)
    imports: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom):
            imports.update(_bindings(node, package))
    scopes = tuple(_scopes(tree))
    classes = frozenset(qualname for qualname, scope in scopes if isinstance(scope, ast.ClassDef))
    local: dict[str, str] = {}
    for qualname in sorted(classes, key=lambda found: found.count(".")):
        local.setdefault(qualname.rsplit(".", 1)[-1], qualname)
    return _Module(name, tree, imports, scopes, classes, local)


def _qualify(module: _Module, node: ast.expr) -> str | None:
    if isinstance(node, ast.Call | ast.Subscript):
        return _qualify(module, node.func if isinstance(node, ast.Call) else node.value)
    if isinstance(node, ast.Attribute):
        owner = _qualify(module, node.value)
        return f"{owner}.{node.attr}" if owner else None
    if not isinstance(node, ast.Name):
        return None
    if node.id in module.imports:
        return module.imports[node.id]
    return f"{module.name}.{module.local.get(node.id, node.id)}"


def _split(modules: Mapping[str, _Module], name: str) -> tuple[_Module | None, str]:
    parts = name.split(".")
    for end in range(len(parts) - 1, 0, -1):
        owner = modules.get(".".join(parts[:end]))
        if owner is not None:
            return owner, ".".join(parts[end:])
    return None, name


def _canonical(modules: Mapping[str, _Module], name: str) -> str:
    for _hop in range(_MAX_HOPS):
        owner, rest = _split(modules, name)
        if owner is None or rest in owner.classes:
            return name
        head, _, tail = rest.partition(".")
        target = owner.imports.get(head)
        if target is None:
            return name
        name = f"{target}.{tail}" if tail else target
    return name


def _resolve(modules: Mapping[str, _Module], module: _Module, node: ast.expr) -> str | None:
    qualified = _qualify(module, node)
    return _canonical(modules, qualified) if qualified else None


def _class_bases(
    module: _Module, modules: Mapping[str, _Module]
) -> Iterator[tuple[str, tuple[str, ...]]]:
    for qualname, scope in module.scopes:
        if isinstance(scope, ast.ClassDef):
            resolved = (_resolve(modules, module, base) for base in scope.bases)
            yield f"{module.name}.{qualname}", tuple(name for name in resolved if name)


def _routers(
    module: _Module, modules: Mapping[str, _Module], factories: frozenset[str]
) -> Iterator[str]:
    for node in ast.walk(module.tree):
        if not isinstance(node, ast.Assign | ast.AnnAssign) or node.value is None:
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        if isinstance(node.value, ast.Call) and _resolve(modules, module, node.value) in factories:
            yield from (f"{module.name}.{t.id}" for t in targets if isinstance(t, ast.Name))


def _reaches(start: str, bases: Mapping[str, tuple[str, ...]], roots: frozenset[str]) -> bool:
    seen: set[str] = set()
    pending = [start]
    while pending:
        current = pending.pop()
        if current in roots:
            return True
        if current not in seen:
            seen.add(current)
            pending.extend(bases.get(current, ()))
    return False


def _is_route(scope: ScopeNode, module: _Module, index: _Index) -> bool:
    for decorator in scope.decorator_list:
        target = decorator.func if isinstance(decorator, ast.Call) else decorator
        if not isinstance(target, ast.Attribute):
            continue
        if _resolve(index.modules, module, target.value) in index.routers:
            return True
    return False


def _is_field_class(qualname: str, scope: ast.ClassDef, module: _Module, index: _Index) -> bool:
    decorators = (_resolve(index.modules, module, node) for node in scope.decorator_list)
    if any(name in index.roots.field_class_decorators for name in decorators):
        return True
    return _reaches(f"{module.name}.{qualname}", index.bases, index.roots.field_class_bases)


def _facts(module: _Module, index: _Index) -> Facts:
    protocols: set[str] = set()
    field_classes: set[str] = set()
    routes: set[str] = set()
    for qualname, scope in module.scopes:
        if not isinstance(scope, ast.ClassDef):
            routes.update([qualname] if _is_route(scope, module, index) else [])
            continue
        if index.roots.protocol_bases & set(index.bases[f"{module.name}.{qualname}"]):
            protocols.add(qualname)
        if _is_field_class(qualname, scope, module, index):
            field_classes.add(qualname)
    return Facts(frozenset(protocols), frozenset(field_classes), frozenset(routes))


def facts(trees: Mapping[str, ast.Module], roots: Roots) -> dict[str, Facts]:
    """Args: árvore de cada arquivo (caminho relativo à raiz); raízes de framework.
    Returns: fatos por caminho, com bases e decoradores resolvidos pelo import ou pelo módulo.
    """
    by_path = {path: _module(path, tree) for path, tree in trees.items()}
    modules = {module.name: module for module in by_path.values()}
    bases = {
        class_id: found
        for module in by_path.values()
        for class_id, found in _class_bases(module, modules)
    }
    routers = frozenset(
        _canonical(modules, name)
        for module in by_path.values()
        for name in _routers(module, modules, roots.route_factories)
    )
    index = _Index(modules, bases, routers, roots)
    return {path: _facts(module, index) for path, module in by_path.items()}
