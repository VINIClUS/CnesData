"""Testes da lápide do cnes_db_migrator (MIG-014)."""
import logging
import subprocess
import sys
from pathlib import Path

import pytest
from cnes_db_migrator.run import main

_APP = Path(__file__).resolve().parents[1]


def test_loga_migrator_retired_e_retorna_zero(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="cnes_db_migrator.run")

    assert main() == 0
    assert [r.getMessage() for r in caplog.records] == ["migrator_retired issue=280"]


def test_nao_importa_alembic_nem_cnes_infra() -> None:
    probe = (
        "import sys, cnes_db_migrator.run as r; r.main(); "
        "print(sorted(m for m in sys.modules "
        "if m.split('.')[0] in {'alembic', 'sqlalchemy', 'cnes_infra'}))"
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True,
    )
    assert result.stdout.strip() == "[]"


def test_manifest_e_dockerfile_sem_dependencias() -> None:
    manifest = (_APP / "pyproject.toml").read_text(encoding="utf-8")
    dockerfile = (_APP / "Dockerfile").read_text(encoding="utf-8")

    assert "dependencies = []" in manifest
    assert "cnes_infra" not in dockerfile
    assert "COPY packages/" not in dockerfile
