"""A imagem configura o jemalloc do Polars e o alocador aceita os valores."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

DOCKERFILE = Path(__file__).resolve().parents[1] / "Dockerfile"


def _allocator_conf() -> str:
    final_stage = DOCKERFILE.read_text(encoding="utf-8").rsplit("\nFROM ", 1)[-1]
    assert final_stage.count("_RJEM_MALLOC_CONF") == 1, "env_missing_or_repeated"
    found = re.search(r"^ENV _RJEM_MALLOC_CONF=(\S+)$", final_stage, re.MULTILINE)
    assert found is not None, "env_malformed name=_RJEM_MALLOC_CONF"
    return found.group(1)


def test_imagem_devolve_memoria_liberada_pelo_polars_em_100_ms() -> None:
    result = subprocess.run(
        [sys.executable, "-c", "import polars"],
        env={**os.environ, "_RJEM_MALLOC_CONF": f"{_allocator_conf()},stats_print:true"},
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )

    assert "<jemalloc>" not in result.stderr
    assert "opt.dirty_decay_ms: 100 " in result.stderr
    assert "opt.muzzy_decay_ms: 0 " in result.stderr
