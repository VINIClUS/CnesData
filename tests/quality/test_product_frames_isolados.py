"""Product frames vendorizados pelo broker do infra-ansible carregam só com stdlib."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_INFRA = "packages/cnes_infra/src/cnes_infra"
# Mesmos nomes e ordem de PRODUCT_FRAMES em infra-ansible tools/cnesdata_delivery/mode_broker.py,
# que executa os bytes pinados isolados, só com estes 5 módulos em sys.modules.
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


def test_frames_vendorizados_carregam_so_com_stdlib_e_o_proprio_conjunto() -> None:
    assert _load(_repo_frames()) == [[name, "ok"] for name, _ in _FRAMES]


def test_carregador_acusa_import_de_runtime_fora_do_conjunto(tmp_path: Path) -> None:
    name, path = _FRAMES[0]
    poisoned = tmp_path / "dynamodb_keys.py"
    poisoned.write_text((_ROOT / path).read_text(encoding="utf-8") + "\nimport pydantic\n")

    loaded = _load([(name, poisoned), *_repo_frames()[1:]])

    assert loaded[0] == [name, "ModuleNotFoundError: No module named 'pydantic'"]
