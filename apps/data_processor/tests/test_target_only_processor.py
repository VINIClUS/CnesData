"""Write-fence MIG-012: o processor só compõe os perfis local e aws e falha fechado."""
from __future__ import annotations

import asyncio
import importlib.util
import logging
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, patch

import pytest

from data_processor.main import main

if TYPE_CHECKING:
    from pathlib import Path

_TIMEOUT_SECONDS = 5


def _set_profile(monkeypatch: pytest.MonkeyPatch, profile: str | None) -> None:
    if profile is None:
        monkeypatch.delenv("PROFILE", raising=False)
    else:
        monkeypatch.setenv("PROFILE", profile)


@pytest.mark.parametrize("profile", [None, "legacy", "vps"], ids=["ausente", "legacy", "vps"])
async def test_rejeita_perfil_fora_de_local_e_aws(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    profile: str | None,
) -> None:
    _set_profile(monkeypatch, profile)
    caplog.set_level(logging.ERROR, logger="data_processor.main")

    with (
        patch("data_processor.main._setup_logging"),
        patch("data_processor.main.init_telemetry"),
    ):
        rc = await asyncio.wait_for(main(), timeout=_TIMEOUT_SECONDS)

    assert rc != 0
    assert [r.getMessage() for r in caplog.records if r.name == "data_processor.main"] == [
        f"profile_required profile={profile or ''}",
    ]


async def test_perfil_local_continua_compondo(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setenv("PROFILE", "local")
    monkeypatch.setenv("TENANT_ID", "354130")
    monkeypatch.setenv("DATA_DIR", str(tmp_path))

    with (
        patch("data_processor.main._setup_logging"),
        patch("data_processor.main.init_telemetry"),
        patch("data_processor.main._poll_until_shutdown", new_callable=AsyncMock) as poll,
    ):
        rc = await asyncio.wait_for(main(), timeout=_TIMEOUT_SECONDS)

    assert rc == 0
    poll.assert_awaited_once()


@pytest.mark.parametrize("module", [
    "data_processor.poll", "data_processor.consumer", "data_processor.processor",
    "data_processor.cdc_merger", "cnes_infra.storage",
])
def test_modulos_da_fila_legada_nao_existem_mais(module: str) -> None:
    assert importlib.util.find_spec(module) is None
