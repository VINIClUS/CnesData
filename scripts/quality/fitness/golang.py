"""Adapter Go: `go list -json` e fatos do extrator por GOOS, unidos por pacote."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, cast

from scripts.quality.fitness.metrics import Component, Coupling, Kind, Units

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

type Run = tuple[str, str]
type _Json = dict[str, object]

_MAIN = "main"
_INTERNAL = "/internal/"


@dataclass
class _Package:
    name: str
    package: str
    directory: str
    imports: set[str] = field(default_factory=set)


def parse_stream(text: str) -> list[_Json]:
    """Returns: os objetos JSON concatenados que `go list -json` imprime."""
    decoder = json.JSONDecoder()
    found: list[_Json] = []
    index = 0
    while (index := _skip_space(text, index)) < len(text):
        value, index = decoder.raw_decode(text, index)
        found.append(cast("_Json", value))
    return found


def _skip_space(text: str, index: int) -> int:
    while index < len(text) and text[index].isspace():
        index += 1
    return index


def _relative(import_path: str, module: str) -> str:
    return import_path.removeprefix(module).lstrip("/") or "."


def _packages(runs: Sequence[Run], root: Path) -> dict[str, _Package]:
    found: dict[str, _Package] = {}
    for listing, _facts in runs:
        for raw in parse_stream(listing):
            module = str(cast("_Json", raw.get("Module") or {}).get("Path", ""))
            path = str(raw["ImportPath"])
            directory = Path(str(raw["Dir"])).relative_to(root).as_posix()
            entry = found.setdefault(
                path, _Package(_relative(path, module), str(raw["Name"]), directory)
            )
            imports = cast("list[str]", raw.get("Imports") or [])
            entry.imports |= {item for item in imports if item.startswith(f"{module}/")}
    return found


def _files(runs: Sequence[Run]) -> dict[str, _Json]:
    found: dict[str, _Json] = {}
    for _listing, facts in runs:
        for item in cast("list[_Json]", json.loads(facts or "[]")):
            if not item["generated"]:
                found[str(item["file"])] = item
    return found


def _decls(files: Iterable[_Json], key: str) -> list[_Json]:
    return [decl for item in files for decl in cast("list[_Json]", item[key])]


def _units(files: list[_Json]) -> Units:
    types, funcs = _decls(files, "types"), _decls(files, "funcs")
    methods: dict[str, list[_Json]] = defaultdict(list)
    for func in funcs:
        if func["receiver"] and func["exported"]:
            methods[str(func["receiver"])].append(func)
    exported = [item for item in types if item["exported"] and item["kind"] != "alias"]
    abstract = sum(item["kind"] == "interface" for item in exported)
    concrete = [i for i in exported if i["kind"] != "interface" and methods[str(i["name"])]]
    top = [func for func in funcs if func["exported"] and not func["receiver"]]
    surface = sum(1 + cast("int", func["params"]) for func in top)
    for item in concrete:
        surface += 1 + sum(1 + cast("int", m["params"]) for m in methods[str(item["name"])])
    return Units(
        abstract=abstract,
        concrete=len(concrete) + len(top),
        data=len(exported) - abstract - len(concrete),
        surface=surface,
        statements=sum(cast("int", func["statements"]) for func in funcs),
    )


def _kind(package: _Package, efferent: int) -> Kind:
    if package.package == _MAIN:
        return "main"
    if _INTERNAL in f"/{package.name}/" and efferent == 0:
        return "folha-idiomatica"
    return "componente"


def measure_packages(runs: Sequence[Run], root: Path) -> list[Component]:
    """Args: por GOOS, (`go list -json`, fatos do extrator); raiz do repo.
    Returns: um componente por pacote, com arquivos e imports unidos entre os GOOS.
    """
    packages = _packages(runs, root)
    files: dict[str, list[_Json]] = defaultdict(list)
    for item in _files(runs).values():
        files[str(item["package"])].append(item)
    afferent: dict[str, set[str]] = defaultdict(set)
    for path, package in packages.items():
        for imported in package.imports:
            afferent[imported].add(path)
    components = [
        Component(
            package.name,
            package.directory,
            Coupling(len(afferent[path]), len(package.imports)),
            _units(files[path]),
            _kind(package, len(package.imports)),
        )
        for path, package in packages.items()
    ]
    return sorted(components, key=lambda component: component.name)


def file_complexity(runs: Sequence[Run], root: Path) -> dict[str, int]:
    """Returns: soma da complexidade das funções por arquivo Go não gerado, relativo à raiz."""
    return {
        Path(path).relative_to(root).as_posix(): sum(
            cast("int", func["complexity"]) for func in cast("list[_Json]", item["funcs"])
        )
        for path, item in _files(runs).items()
    }
