"""Write-fence MIG-012: o processor só compõe o perfil aws e falha fechado."""

from __future__ import annotations

import importlib.util
import logging

import pytest

from data_processor.main import main


def _set_profile(monkeypatch: pytest.MonkeyPatch, profile: str | None) -> None:
    if profile is None:
        monkeypatch.delenv("PROFILE", raising=False)
    else:
        monkeypatch.setenv("PROFILE", profile)


@pytest.mark.parametrize("profile", [None, "legacy", "vps"], ids=["ausente", "legacy", "vps"])
def test_rejeita_perfil_fora_de_aws(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    profile: str | None,
) -> None:
    _set_profile(monkeypatch, profile)
    caplog.set_level(logging.ERROR, logger="data_processor.main")

    rc = main()

    assert rc != 0
    assert [r.getMessage() for r in caplog.records if r.name == "data_processor.main"] == [
        f"profile_required profile={profile or ''}",
    ]


@pytest.mark.parametrize(
    "module",
    [
        "data_processor.poll",
        "data_processor.consumer",
        "data_processor.processor",
        "data_processor.cdc_merger",
        "cnes_infra.storage",
    ],
)
def test_modulos_da_fila_legada_nao_existem_mais(module: str) -> None:
    assert importlib.util.find_spec(module) is None
