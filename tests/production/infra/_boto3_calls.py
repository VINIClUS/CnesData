"""Extração por AST das chamadas boto3 feitas por módulos Python do deploy."""

import ast
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

FACTORIES = frozenset({"client", "resource"})
OPERATIONS = {"get_paginator": "{}", "get_waiter": "waiter:{}"}
SPLATS = frozenset({None, "CopySource"})
SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Module)

type Dicts = Mapping[str, set[str]]


@dataclass(frozen=True)
class Boto3Call:
    path: str
    line: int
    service: str
    method: str
    arguments: frozenset[str] | None

    @property
    def key(self) -> str:
        if self.arguments is None:
            return f"{self.service}.{self.method}@unresolved"
        return f"{self.service}.{self.method}{'@version' if 'VersionId' in self.arguments else ''}"


def _string(node: ast.expr | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _root(node: ast.expr) -> str | None:
    while isinstance(node, ast.Attribute | ast.Call):
        node = node.value if isinstance(node, ast.Attribute) else node.func
    return node.id if isinstance(node, ast.Name) else None


def _assignments(scope: ast.AST) -> list[tuple[ast.expr, ast.expr]]:
    found: list[tuple[ast.expr, ast.expr]] = []
    for node in ast.walk(scope):
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            found.append((node.targets[0], node.value))
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            found.append((node.target, node.value))
    return sorted(found, key=lambda pair: (pair[0].lineno, pair[0].col_offset))


def _scope_dicts(scope: ast.AST) -> dict[str, set[str]]:
    dicts: dict[str, set[str]] = {}
    for target, value in _assignments(scope):
        if isinstance(target, ast.Name) and isinstance(value, ast.Dict):
            dicts.setdefault(target.id, set()).update(_dict_keys(value, {}) or set())
        elif isinstance(target, ast.Subscript) and isinstance(target.value, ast.Name):
            key = _string(target.slice)
            dicts.setdefault(target.value.id, set()).update({key} if key else set())
    return dicts


def _dict_keys(value: ast.expr, dicts: Dicts) -> set[str] | None:
    if isinstance(value, ast.Dict):
        return {key for item in value.keys if (key := _string(item)) is not None}
    return dicts.get(value.id) if isinstance(value, ast.Name) else None


def _arguments(call: ast.Call, dicts: Dicts) -> frozenset[str] | None:
    names: set[str] = set()
    for keyword in call.keywords:
        if keyword.arg in SPLATS:
            nested = _dict_keys(keyword.value, dicts)
            if nested is None:
                return None
            names |= nested
        if keyword.arg is not None:
            names.add(keyword.arg)
    return frozenset(names)


def _operation(call: ast.Call, method: str) -> str:
    template = OPERATIONS.get(method)
    name = _string(call.args[0]) if template and call.args else None
    return template.format(name) if template and name else method


def _scope(node: ast.AST, parents: Mapping[ast.AST, ast.AST]) -> ast.AST:
    while not isinstance(node, SCOPES):
        node = parents[node]
    return node


@dataclass
class _Module:
    path: Path
    tree: ast.Module
    roots: set[str] = field(default_factory=set)
    factories: set[str] = field(default_factory=set)
    names: dict[str, str] = field(default_factory=dict)

    @classmethod
    def parse(cls, path: Path) -> "_Module":
        module = cls(path, ast.parse(path.read_text(encoding="utf-8")))
        for node in ast.walk(module.tree):
            if isinstance(node, ast.Import):
                module.roots.update(
                    (alias.asname or alias.name).split(".")[0]
                    for alias in node.names
                    if alias.name.split(".")[0] == "boto3"
                )
            elif isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "boto3":
                for alias in node.names:
                    bound = module.factories if alias.name in FACTORIES else module.roots
                    bound.add(alias.asname or alias.name)
        return module

    def factory_service(self, node: ast.expr) -> str | None:
        if not isinstance(node, ast.Call) or not node.args:
            return None
        func = node.func
        direct = isinstance(func, ast.Name) and func.id in self.factories
        chained = (
            isinstance(func, ast.Attribute)
            and func.attr in FACTORIES
            and (_root(func.value) in self.roots)
        )
        return _string(node.args[0]) if direct or chained else None

    def service(self, node: ast.expr, attributes: Mapping[str, str]) -> str | None:
        if isinstance(node, ast.Name):
            return self.names.get(node.id)
        if isinstance(node, ast.Attribute):
            return attributes.get(node.attr)
        return self.factory_service(node)

    def bind(self, attributes: dict[str, str]) -> None:
        for target, value in _assignments(self.tree):
            service = self.service(value, attributes)
            if service is not None and isinstance(target, ast.Name):
                self.names[target.id] = service
            elif service is not None and isinstance(target, ast.Attribute):
                attributes[target.attr] = service

    def calls(self, root: Path, attributes: Mapping[str, str]) -> list[Boto3Call]:
        parents = {
            child: parent
            for parent in ast.walk(self.tree)
            for child in ast.iter_child_nodes(parent)
        }
        found: list[Boto3Call] = []
        for node in ast.walk(self.tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            service = self.service(node.func.value, attributes)
            if service is None:
                continue
            arguments = _arguments(node, _scope_dicts(_scope(node, parents)))
            method = _operation(node, node.func.attr)
            relative = str(self.path.relative_to(root))
            found.append(Boto3Call(relative, node.lineno, service, method, arguments))
        return found


def boto3_calls(root: Path, paths: list[Path]) -> list[Boto3Call]:
    """Args: Raiz do repo e módulos a ler.
    Returns: Chamadas a clientes boto3, seguindo alias, Session, paginator e chaves de kwargs.
    """
    modules = [_Module.parse(path) for path in paths]
    services = {
        service
        for module in modules
        for node in ast.walk(module.tree)
        if isinstance(node, ast.expr) and (service := module.factory_service(node)) is not None
    }
    attributes = {service: service for service in services}
    for module in modules:
        module.bind(attributes)
    calls = [call for module in modules for call in module.calls(root, attributes)]
    return sorted(calls, key=lambda call: (call.path, call.line))
