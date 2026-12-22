"""Sonda rodada em subprocesso por test_hypothesis_profiles.py; grava o perfil ativo."""

import json
import os
from pathlib import Path

from hypothesis import settings


def test_relata_perfil_ativo() -> None:
    ativo = settings.default
    assert ativo is not None
    relatorio = {
        "nome": settings.get_current_profile_name(),
        "max_examples": ativo.max_examples,
        "derandomize": ativo.derandomize,
        "deadline": None if ativo.deadline is None else "definido",
    }
    Path(os.environ["PROBE_REPORT"]).write_text(json.dumps(relatorio), encoding="utf-8")
