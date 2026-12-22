"""Frames de produto carregados isolados, só com stdlib e o próprio conjunto."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

_ROOT = Path(__file__).resolve().parents[2]
_INFRA = "packages/cnes_infra/src/cnes_infra"
# Nomes e ordem do conjunto pinado pelo consumidor externo, que executa os bytes isolados,
# só com estes 5 módulos em sys.modules.
_FRAMES = (
    ("cnes_infra.control_plane.dynamodb_keys", f"{_INFRA}/control_plane/dynamodb_keys.py"),
    (
        "cnes_domain.orchestration.mode_canary",
        "packages/cnes_domain/src/cnes_domain/orchestration/mode_canary.py",
    ),
    ("cnes_infra.aws.mode_canary_frames", f"{_INFRA}/aws/mode_canary_frames.py"),
    ("cnes_infra.aws.mode_canary_dispatch", f"{_INFRA}/aws/mode_canary_dispatch.py"),
    ("cnes_infra.aws.mode_canary_unit_observe", f"{_INFRA}/aws/mode_canary_unit_observe.py"),
)
_LOADER = """
import importlib.util, json, sys
results = []
for name, origin in zip(sys.argv[1::2], sys.argv[2::2]):
    with open(origin, "rb") as handle:
        raw = handle.read()
    spec = importlib.util.spec_from_loader(name, loader=None, origin=origin)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        exec(compile(raw, origin, "exec"), module.__dict__)
        results.append([name, "ok"])
    except Exception as error:
        results.append([name, f"{type(error).__name__}: {error}"])
print(json.dumps(results))
"""


def _load(frames: list[tuple[str, Path]]) -> list[list[str]]:
    args = [part for name, path in frames for part in (name, str(path))]
    result = subprocess.run(  # noqa: S603 - o próprio interpretador, sem site-packages
        [sys.executable, "-I", "-S", "-c", _LOADER, *args],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def _repo_frames() -> list[tuple[str, Path]]:
    return [(name, _ROOT / path) for name, path in _FRAMES]


def _is_type_checking(test: ast.expr) -> bool:
    if isinstance(test, ast.Attribute):
        return test.attr == "TYPE_CHECKING"
    return isinstance(test, ast.Name) and test.id == "TYPE_CHECKING"


def _runtime_imports(nodes: Iterable[ast.AST]) -> Iterator[str]:
    for node in nodes:
        if isinstance(node, ast.If) and _is_type_checking(node.test):
            yield from _runtime_imports(node.orelse)
        elif isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            yield "." * node.level + (node.module or "")
        else:
            yield from _runtime_imports(ast.iter_child_nodes(node))


def _foreign_imports(path: Path) -> list[str]:
    own = {name for name, _ in _FRAMES}
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return [
        module
        for module in _runtime_imports([tree])
        if module not in own and module.split(".")[0] not in sys.stdlib_module_names
    ]


def test_frames_vendorizados_carregam_so_com_stdlib_e_o_proprio_conjunto() -> None:
    assert _load(_repo_frames()) == [[name, "ok"] for name, _ in _FRAMES]


def test_carregador_acusa_import_de_runtime_fora_do_conjunto(tmp_path: Path) -> None:
    name, path = _FRAMES[0]
    poisoned = tmp_path / "dynamodb_keys.py"
    poisoned.write_text((_ROOT / path).read_text(encoding="utf-8") + "\nimport pydantic\n")

    loaded = _load([(name, poisoned), *_repo_frames()[1:]])

    assert loaded[0] == [name, "ModuleNotFoundError: No module named 'pydantic'"]


_SEMENTE_EM_FUNCAO = "\n\ndef _tardio() -> None:\n    import pydantic\n"


def test_carregador_nao_executa_import_dentro_de_funcao(tmp_path: Path) -> None:
    name, path = _FRAMES[0]
    poisoned = tmp_path / "dynamodb_keys.py"
    poisoned.write_text((_ROOT / path).read_text(encoding="utf-8") + _SEMENTE_EM_FUNCAO)

    assert _load([(name, poisoned), *_repo_frames()[1:]])[0] == [name, "ok"]


@pytest.mark.parametrize(("name", "path"), _FRAMES)
def test_frames_so_importam_stdlib_ou_o_proprio_conjunto_em_qualquer_nivel(
    name: str, path: str
) -> None:
    assert _foreign_imports(_ROOT / path) == [], name


@pytest.mark.parametrize(
    "seed",
    [
        _SEMENTE_EM_FUNCAO,
        "\n\nclass _C:\n    def m(self) -> None:\n        from pydantic import BaseModel\n",
        "\n\nif TYPE_CHECKING:\n    pass\nelse:\n    import pydantic.fields\n",
    ],
)
def test_varredura_acusa_import_de_runtime_fora_do_conjunto(tmp_path: Path, seed: str) -> None:
    _, path = _FRAMES[0]
    poisoned = tmp_path / "dynamodb_keys.py"
    poisoned.write_text((_ROOT / path).read_text(encoding="utf-8") + seed)

    assert [module.split(".")[0] for module in _foreign_imports(poisoned)] == ["pydantic"]
