"""Extração por AST das chamadas boto3 feitas por módulos Python do deploy."""

import ast
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Boto3Call:
    path: str
    line: int
    service: str
    method: str
    versioned: bool

    @property
    def key(self) -> str:
        return f"{self.service}.{self.method}{'@version' if self.versioned else ''}"


def _client_service(node: ast.expr) -> str | None:
    if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
        return None
    receiver = node.func.value
    if not (isinstance(receiver, ast.Name) and receiver.id == "boto3"):
        return None
    if node.func.attr != "client" or not node.args:
        return None
    service = node.args[0]
    if isinstance(service, ast.Constant) and isinstance(service.value, str):
        return service.value
    return None


def _receiver_service(receiver: ast.expr, services: set[str]) -> str | None:
    direct = _client_service(receiver)
    if direct is not None:
        return direct
    if isinstance(receiver, ast.Attribute) and receiver.attr in services:
        return receiver.attr
    return None


def boto3_calls(root: Path, paths: list[Path]) -> list[Boto3Call]:
    """Args: Raiz do repo e módulos a ler.
    Returns: Chamadas a clientes criados por boto3.client("<serviço>"), com linha e VersionId.
    """
    trees = {path: ast.parse(path.read_text(encoding="utf-8")) for path in paths}
    nodes = [(path, node) for path, tree in trees.items() for node in ast.walk(tree)]
    services = {
        service for _, node in nodes
        if isinstance(node, ast.expr) and (service := _client_service(node)) is not None
    }
    calls: list[Boto3Call] = []
    for path, node in nodes:
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        service = _receiver_service(node.func.value, services)
        if service is None:
            continue
        versioned = any(keyword.arg == "VersionId" for keyword in node.keywords)
        relative = str(path.relative_to(root))
        calls.append(Boto3Call(relative, node.lineno, service, node.func.attr, versioned))
    return sorted(calls, key=lambda call: (call.path, call.line))
