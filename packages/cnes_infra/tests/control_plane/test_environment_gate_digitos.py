"""Regressão: período do environment gate aceita só dígitos ASCII (#776)."""

import pytest

from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key


def test_rejeita_periodo_com_digito_nao_ascii() -> None:
    with pytest.raises(ValueError, match="reason=invalid_period"):
        attempts_key("prod", "\u0662\u0660\u0662\u0666-09")
