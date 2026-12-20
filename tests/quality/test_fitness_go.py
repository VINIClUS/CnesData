"""Calibração Go: pacote como unidade, união de GOOS, interfaces no consumidor e mains fora de D."""

from __future__ import annotations

import json
from pathlib import Path

from scripts.quality.fitness.golang import Run, file_complexity, measure_packages
from scripts.quality.fitness.metrics import Component, Coupling, Units

_MODULE = "m"
_ROOT = Path("/repo")
_DIR = "apps/agent"


def _package(rel: str, imports: list[str], files: list[str], name: str = "") -> dict[str, object]:
    return {
        "Dir": str(_ROOT / _DIR / rel),
        "ImportPath": f"{_MODULE}/{rel}",
        "Name": name or rel.rsplit("/", 1)[-1],
        "GoFiles": files,
        "Imports": imports,
        "Module": {"Path": _MODULE},
    }


def _file(rel: str, name: str, **decls: list[dict[str, object]]) -> dict[str, object]:
    return {
        "package": f"{_MODULE}/{rel}",
        "name": rel.rsplit("/", 1)[-1],
        "file": str(_ROOT / _DIR / rel / name),
        "generated": name.startswith("generated"),
        "types": decls.get("types", []),
        "funcs": decls.get("funcs", []),
    }


def _type(name: str, kind: str) -> dict[str, object]:
    return {"name": name, "exported": name[0].isupper(), "kind": kind}


def _func(name: str, receiver: str = "", params: int = 0, **extra: int) -> dict[str, object]:
    return {
        "name": name,
        "receiver": receiver,
        "exported": name[0].isupper(),
        "params": params,
        "statements": extra.get("statements", 0),
        "complexity": extra.get("complexity", 1),
    }


def _run(packages: list[dict[str, object]], files: list[dict[str, object]]) -> Run:
    return "".join(json.dumps(package) for package in packages), json.dumps(files)


def _by_name(runs: list[Run]) -> dict[str, Component]:
    return {c.name: c for c in measure_packages(runs, _ROOT)}


_WORKER_FILES = [
    _file(
        "internal/worker",
        "worker.go",
        types=[
            _type("Port", "interface"),
            _type("Worker", "struct"),
            _type("Config", "struct"),
            _type("Alias", "alias"),
            _type("estado", "struct"),
        ],
        funcs=[
            _func("New", params=2, statements=3),
            _func("Run", "Worker", params=1, statements=5, complexity=4),
            _func("passo", "Worker", statements=2, complexity=2),
        ],
    ),
    _file("internal/worker", "generated.go", types=[_type("Client", "interface")]),
]


def test_unidades_go_seguem_a_calibracao() -> None:
    packages = [
        _package("internal/worker", ["m/internal/queue", "fmt"], ["worker.go", "generated.go"]),
        _package("internal/queue", [], ["queue.go"]),
    ]

    worker = _by_name([_run(packages, _WORKER_FILES)])["internal/worker"]

    assert worker.units == Units(abstract=1, concrete=2, data=1, surface=6, statements=10)
    assert worker.path == "apps/agent/internal/worker"


def test_acoplamento_go_conta_pacotes_do_modulo_e_une_os_goos() -> None:
    linux = [
        _package("internal/worker", ["m/internal/queue", "os"], ["worker.go"]),
        _package("internal/queue", ["m/internal/platform"], ["queue.go"]),
        _package("internal/platform", [], ["platform_linux.go"]),
    ]
    windows = [
        _package("internal/worker", ["m/internal/queue", "m/internal/platform"], ["worker.go"]),
        _package("internal/queue", ["m/internal/platform"], ["queue.go"]),
        _package("internal/platform", [], ["platform_windows.go"]),
    ]

    found = _by_name([_run(linux, []), _run(windows, [])])

    assert found["internal/worker"].coupling == Coupling(afferent=0, efferent=2)
    assert found["internal/platform"].coupling == Coupling(afferent=2, efferent=0)


def test_main_e_folha_interna_ficam_fora_de_d() -> None:
    packages = [
        _package("cmd/agent", ["m/internal/queue"], ["main.go"], name="main"),
        _package("internal/queue", [], ["queue.go"]),
        _package("pkg/api", ["m/internal/queue"], ["api.go"]),
    ]

    found = _by_name([_run(packages, [])])

    assert found["cmd/agent"].kind == "main"
    assert found["internal/queue"].kind == "folha-idiomatica"
    assert found["pkg/api"].kind == "componente"


def test_complexidade_por_arquivo_ignora_gerados_e_soma_funcoes() -> None:
    packages = [_package("internal/worker", [], ["worker.go", "generated.go"])]

    found = file_complexity([_run(packages, _WORKER_FILES)], _ROOT)

    assert found == {"apps/agent/internal/worker/worker.go": 7}
