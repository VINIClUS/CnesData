"""lint-imports bloqueia import proibido sem ratchet."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

_LINT_IMPORTS = Path(sys.executable).parent / "lint-imports"
_CONFIG = """
[importlinter]
root_packages =
    qlt_dominio
    qlt_infra
include_external_packages = True

[importlinter:contract:dominio-sem-infra]
name = dominio sem infra nem HTTP
type = forbidden
source_modules =
    qlt_dominio
forbidden_modules =
    qlt_infra
    httpx
"""


def _lint(raiz: Path, codigo_do_dominio: str) -> subprocess.CompletedProcess[str]:
    for pacote in ("qlt_dominio", "qlt_infra"):
        (raiz / pacote).mkdir()
        (raiz / pacote / "__init__.py").write_text("", encoding="utf-8")
    (raiz / "qlt_dominio" / "regras.py").write_text(codigo_do_dominio, encoding="utf-8")
    (raiz / ".importlinter").write_text(_CONFIG, encoding="utf-8")
    caminho = os.pathsep.join(filter(None, [str(raiz), os.environ.get("PYTHONPATH")]))
    return subprocess.run(  # noqa: S603 - lint-imports do próprio venv
        [str(_LINT_IMPORTS), "--no-logo", "--no-cache", ".importlinter"],
        cwd=raiz,
        env={**os.environ, "PYTHONPATH": caminho},
        capture_output=True,
        text=True,
        check=False,
    )


def test_dominio_sem_import_proibido_passa(tmp_path: Path) -> None:
    result = _lint(tmp_path, "import json\n")

    assert result.returncode == 0, result.stdout + result.stderr
    assert "1 kept, 0 broken" in result.stdout


@pytest.mark.parametrize(
    ("codigo", "proibido"),
    [("from qlt_infra import x\n", "qlt_infra"), ("import httpx\n", "httpx")],
)
def test_import_proibido_semeado_no_dominio_falha(
    tmp_path: Path, codigo: str, proibido: str
) -> None:
    result = _lint(tmp_path, codigo)

    assert result.returncode == 1
    assert f"qlt_dominio.regras -> {proibido}" in result.stdout
