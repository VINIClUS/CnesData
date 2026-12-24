"""Testes do helper central_api.http.validation_errors.validation_error."""

from __future__ import annotations

from typing import cast

from central_api.http.validation_errors import validation_error


def test_detail_e_lista_com_loc_msg_type():
    exc = validation_error("algo_deu_errado", loc=["body", "campo"])
    assert exc.status_code == 422
    assert isinstance(exc.detail, list)
    assert exc.detail == [
        {"loc": ["body", "campo"], "msg": "algo_deu_errado", "type": "value_error"},
    ]


def test_loc_default_e_body():
    exc = validation_error("sem_loc_explicito")
    assert cast("list[dict[str, object]]", exc.detail)[0]["loc"] == ["body"]
