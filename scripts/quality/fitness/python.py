"""Adapter Python: unidades por AST, grafo de imports pelo grimp e componentes por pacote."""

from __future__ import annotations

import ast
import builtins
from dataclasses import dataclass
from pathlib import PurePath
from typing import TYPE_CHECKING

from scripts.quality.adapters.framework_facts import Facts, Roots, facts
from scripts.quality.fitness.metrics import Component, Coupling, Graph, Units, measure_coupling

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping, Sequence

type _Function = ast.FunctionDef | ast.AsyncFunctionDef

_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)
_SELF = frozenset({"self", "cls"})
_SRC = "src"
_INIT = "__init__"
_MIXIN_MINIMUM = 2
_DECISIONS = (
    ast.If,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.ExceptHandler,
    ast.IfExp,
    ast.match_case,
)
_ROOTS = Roots(
    route_factories=frozenset(),
    protocol_bases=frozenset({"typing.Protocol", "typing_extensions.Protocol", "abc.ABC"}),
    field_class_bases=frozenset(
        {
            "pydantic.BaseModel",
            "pydantic_settings.BaseSettings",
            "enum.Enum",
            "enum.StrEnum",
            "enum.IntEnum",
            "enum.Flag",
            "enum.IntFlag",
            "pandera.DataFrameModel",
            "typing.TypedDict",
            "typing.NamedTuple",
        }
    ),
    field_class_decorators=frozenset({"dataclasses.dataclass"}),
)
_BUILTIN_ERRORS = frozenset(
    name
    for name, value in vars(builtins).items()
    if isinstance(value, type) and issubclass(value, BaseException)
)


@dataclass(frozen=True)
class ModuleFacts:
    path: str
    module: str
    package: bool
    units: Units
    complexity: int


@dataclass(frozen=True)
class Mixin:
    path: str
    qualname: str
    bases: tuple[str, ...]


def module_name(path: str) -> tuple[str, bool]:
    """Returns: nome do módulo a partir do caminho em `src` e se é `__init__` de pacote."""
    parts = list(PurePath(path).with_suffix("").parts)
    if _SRC in parts:
        parts = parts[parts.index(_SRC) + 1 :]
    package = parts[-1] == _INIT
    return ".".join(parts[:-1] if package else parts), package


def _last_name(node: ast.expr) -> str:
    target = node.func if isinstance(node, ast.Call) else node
    target = target.value if isinstance(target, ast.Subscript) else target
    if isinstance(target, ast.Attribute):
        return target.attr
    return target.id if isinstance(target, ast.Name) else ""


def _public(name: str) -> bool:
    return not name.startswith("_")


def _methods(node: ast.ClassDef) -> list[_Function]:
    return [child for child in node.body if isinstance(child, _FUNCTIONS)]


def _body(function: _Function) -> list[ast.stmt]:
    return [statement for statement in function.body if not _is_docstring(statement)]


def _is_docstring(statement: ast.stmt) -> bool:
    value = statement.value if isinstance(statement, ast.Expr) else None
    return isinstance(value, ast.Constant) and isinstance(value.value, str)


def _is_stub(function: _Function) -> bool:
    body = _body(function)
    if len(body) != 1:
        return False
    only = body[0]
    if isinstance(only, ast.Expr):
        return isinstance(only.value, ast.Constant) and only.value.value is Ellipsis
    return (
        isinstance(only, ast.Raise)
        and only.exc is not None
        and (_last_name(only.exc) == "NotImplementedError")
    )


def _is_abstract(node: ast.ClassDef, found: Facts) -> bool:
    methods = _methods(node)
    decorated = any(
        _last_name(decorator) == "abstractmethod"
        for method in methods
        for decorator in method.decorator_list
    )
    metaclass = any(_last_name(keyword.value) == "ABCMeta" for keyword in node.keywords)
    stubs = bool(methods) and all(_is_stub(method) for method in methods)
    return node.name in found.protocols or decorated or metaclass or stubs


def _public_methods(node: ast.ClassDef) -> list[_Function]:
    return [method for method in _methods(node) if _public(method.name)]


def _params(function: _Function) -> int:
    arguments = function.args
    names = [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs]
    return sum(argument.arg not in _SELF for argument in names)


def _class_surface(node: ast.ClassDef) -> int:
    init = [method for method in _methods(node) if method.name == _INIT]
    methods = sum(1 + _params(method) for method in _public_methods(node))
    return 1 + sum(_params(method) for method in init) + methods


def _statements(node: ast.AST, inside: bool = False) -> int:
    total = 0
    for child in ast.iter_child_nodes(node):
        counted = isinstance(child, ast.stmt) and not _is_docstring(child)
        total += int(inside and counted)
        total += _statements(child, inside or isinstance(child, _FUNCTIONS))
    return total


def _decisions(node: ast.AST) -> int:
    if isinstance(node, _DECISIONS):
        return 1
    if isinstance(node, ast.BoolOp):
        return len(node.values) - 1
    if isinstance(node, ast.comprehension):
        return 1 + len(node.ifs)
    return int(isinstance(node, _FUNCTIONS))


def complexity(tree: ast.Module) -> int:
    """Returns: soma da complexidade ciclomática aproximada das funções do módulo."""
    return sum(_decisions(node) for node in ast.walk(tree))


def _errors(trees: Mapping[str, ast.Module]) -> frozenset[str]:
    classes = [node for tree in trees.values() for node in ast.walk(tree)]
    classes = [node for node in classes if isinstance(node, ast.ClassDef)]
    found = set(_BUILTIN_ERRORS)
    grew = True
    while grew:
        new = {c.name for c in classes if {_last_name(base) for base in c.bases} & found}
        grew = bool(new - found)
        found |= new
    return frozenset(found - _BUILTIN_ERRORS)


@dataclass(frozen=True)
class _Context:
    facts: Facts
    errors: frozenset[str]


def _class_units(node: ast.ClassDef, context: _Context) -> Units:
    if _is_abstract(node, context.facts):
        return Units(abstract=1)
    data = node.name in context.facts.field_classes or node.name in context.errors
    if data and not _public_methods(node):
        return Units(data=1)
    return Units(concrete=1, surface=_class_surface(node))


def _top_level_units(tree: ast.Module, context: _Context) -> Iterator[Units]:
    for node in tree.body:
        if isinstance(node, _FUNCTIONS) and _public(node.name):
            yield Units(concrete=1, surface=1 + _params(node))
        elif isinstance(node, ast.ClassDef) and _public(node.name):
            yield _class_units(node, context)


def _module_units(path: str, tree: ast.Module, context: _Context) -> Units:
    implementation = Units(statements=_statements(tree))
    if not _public(PurePath(path).stem) and PurePath(path).stem != _INIT:
        return implementation
    return sum(_top_level_units(tree, context), implementation)


def _parse(sources: Mapping[str, str]) -> dict[str, ast.Module]:
    return {path: ast.parse(source, filename=path) for path, source in sources.items()}


def measure_modules(sources: Mapping[str, str]) -> dict[str, ModuleFacts]:
    """Args: código de cada arquivo `.py`, pelo caminho relativo à raiz do repo.
    Returns: unidades, statements e complexidade por caminho.
    """
    trees = _parse(sources)
    found = facts(trees, _ROOTS)
    errors = _errors(trees)
    result: dict[str, ModuleFacts] = {}
    for path, tree in trees.items():
        module, package = module_name(path)
        units = _module_units(path, tree, _Context(found[path], errors))
        result[path] = ModuleFacts(path, module, package, units, complexity(tree))
    return result


def _concrete_classes(trees: Mapping[str, ast.Module]) -> frozenset[str]:
    found = facts(trees, _ROOTS)
    errors = _errors(trees)
    context = {path: _Context(found[path], errors) for path in trees}
    return frozenset(
        node.name
        for path, tree in trees.items()
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and _class_units(node, context[path]).concrete
    )


def mixins(sources: Mapping[str, str]) -> list[Mixin]:
    """Returns: classes com 2+ bases que são classes concretas do projeto (casadas pelo nome)."""
    trees = _parse(sources)
    concrete = _concrete_classes(trees)
    found: list[Mixin] = []
    for path, tree in trees.items():
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            bases = tuple(n for n in map(_last_name, node.bases) if n in concrete)
            if len(bases) >= _MIXIN_MINIMUM:
                found.append(Mixin(path, node.name, bases))
    return sorted(found, key=lambda mixin: (-len(mixin.bases), mixin.path, mixin.qualname))


def load_graph(roots: Sequence[str], packages: frozenset[str]) -> Graph:
    """Args: pacotes raiz importáveis e os nomes de pacote (`__init__`) do repo.
    Returns: arestas entre módulos do repo, de runtime e só de TYPE_CHECKING.
    """
    import grimp

    full = grimp.build_graph(*roots, cache_dir=None)
    runtime = grimp.build_graph(*roots, cache_dir=None, exclude_type_checking_imports=True)

    def edges(graph: grimp.ImportGraph) -> frozenset[tuple[str, str]]:
        return frozenset(
            (module, imported)
            for module in graph.modules
            for imported in graph.find_modules_directly_imported_by(module)
        )

    found = edges(runtime)
    return Graph(packages, found, edges(full) - found)


def components(
    modules: Mapping[str, ModuleFacts],
    graph: Graph,
    namespaces: Mapping[str, str] | None = None,
) -> list[Component]:
    """Args: módulos medidos, grafo e namespaces declarados (nome -> diretório).
    Returns: um componente por pacote, com caminho do diretório, acoplamento e unidades.
    """
    coupling = measure_coupling(graph)
    totals: dict[str, Units] = {}
    paths: dict[str, str] = dict(namespaces or {})
    for found in modules.values():
        name = graph.component(found.module)
        totals[name] = totals.get(name, Units()) + found.units
        if found.package:
            paths[name] = PurePath(found.path).parent.as_posix()
    return [
        Component(name, paths[name], coupling.get(name, Coupling()), totals.get(name, Units()))
        for name in sorted(paths)
    ]


def missing_packages(paths: Iterable[str]) -> list[str]:
    """Returns: diretórios de `src` com `.py` e sem `__init__.py`; o grimp só os enxerga como
    raiz declarada.
    """
    listed = {PurePath(path).as_posix() for path in paths}
    missing: set[str] = set()
    for path in listed:
        parts = PurePath(path).parts
        if _SRC not in parts:
            continue
        for end in range(parts.index(_SRC) + 2, len(parts)):
            directory = PurePath(*parts[:end]).as_posix()
            if f"{directory}/{_INIT}.py" not in listed:
                missing.add(directory)
    return sorted(missing)


def declared_namespaces(text: str) -> dict[str, str]:
    """Args: lista `<diretório> <motivo>` por linha; `#` comenta.
    Returns: diretório -> motivo.
    Raises: ValueError `line=<n>` para entrada sem motivo.
    """
    declared: dict[str, str] = {}
    for number, line in enumerate(text.splitlines(), start=1):
        entry = line.strip()
        if not entry or entry.startswith("#"):
            continue
        directory, _, reason = entry.partition(" ")
        if not reason.strip():
            raise ValueError(f"line={number}")
        declared[directory] = reason.strip()
    return declared


def with_packages(
    modules: Mapping[str, ModuleFacts], namespaces: Mapping[str, str] | None = None
) -> tuple[list[str], frozenset[str]]:
    """Args: módulos medidos e namespaces declarados (nome -> diretório).
    Returns: raízes do grimp (pacotes de topo e namespaces) e todos os pacotes.
    """
    declared = frozenset(namespaces or {})
    packages = frozenset(found.module for found in modules.values() if found.package)
    roots = {name for name in packages if "." not in name} | declared
    return sorted(roots), packages | declared
