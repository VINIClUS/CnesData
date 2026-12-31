"""Evento ilegível da outbox não bloqueia a entrega dos demais (moto)."""

import json
import logging
from datetime import timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError

from cnes_domain.outbox.dispatcher import DispatchResult, dispatch_once
from cnes_infra.control_plane.dynamodb_keys import (
    item_key,
    key_component,
    outbox_key,
    timestamp,
)
from cnes_infra.observability.json_logging import JsonLogFormatter
from packages.cnes_infra.tests.contracts.clock import _NOW
from packages.cnes_infra.tests.control_plane import test_outbox_cursor as shared_cursor_tests
from packages.cnes_infra.tests.control_plane.outbox_cursor_support import OutboxHarness, evento
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME

harness = shared_cursor_tests.harness

_ILEGIVEIS = [
    pytest.param({"S": "{}"}, id="campo_ausente"),
    pytest.param({"S": "nao-json"}, id="json_invalido"),
    pytest.param({"NULL": True}, id="tipo_inesperado"),
]


def _corromper(harness: OutboxHarness, event_id: str, payload: dict[str, Any]) -> None:
    harness.client.update_item(
        TableName=_TABLE_NAME,
        Key=item_key(*outbox_key(event_id)),
        UpdateExpression="SET payload = :payload",
        ExpressionAttributeValues={":payload": payload},
    )


def _item(harness: OutboxHarness, event_id: str) -> dict[str, Any]:
    key = item_key(*outbox_key(event_id))
    return harness.client.get_item(TableName=_TABLE_NAME, Key=key, ConsistentRead=True)["Item"]


@pytest.mark.parametrize("payload", _ILEGIVEIS)
def test_evento_ilegivel_nao_bloqueia_os_demais_da_pagina(
    harness: OutboxHarness, payload: dict[str, Any]
) -> None:
    for index in range(6):
        harness.put(evento(f"e{index}", index))
    _corromper(harness, "e3", payload)
    before = _item(harness, "e3")
    sink = harness.sink()

    assert dispatch_once(harness.adapter, sink, _NOW, 6) == DispatchResult(5, 1)

    assert [event.event_id for event in sink.attempts] == ["e0", "e1", "e2", "e4", "e5"]
    assert harness.restart().read_outbox_page(None, 6).expected.version == 1
    assert _item(harness, "e3") == before


def test_pagina_inteiramente_ilegivel_avanca_o_cursor(harness: OutboxHarness) -> None:
    for index in range(3):
        harness.put(evento(f"e{index}", index))
    for event_id in ("e0", "e1"):
        _corromper(harness, event_id, {"S": "{}"})
    sink = harness.sink()

    assert dispatch_once(harness.adapter, sink, _NOW, 2) == DispatchResult(0, 2)
    assert dispatch_once(harness.adapter, sink, _NOW, 2) == DispatchResult(1, 0)
    assert [event.event_id for event in sink.attempts] == ["e2"]


def test_evento_ilegivel_volta_a_falhar_ate_a_correcao(harness: OutboxHarness) -> None:
    event = evento("event")
    harness.put(event)
    _corromper(harness, "event", {"S": "{}"})
    sink = harness.sink()

    assert dispatch_once(harness.adapter, sink, _NOW, 10) == DispatchResult(0, 1)
    assert dispatch_once(harness.adapter, sink, _NOW, 10) == DispatchResult(0, 1)
    harness.put(event)
    assert dispatch_once(harness.adapter, sink, _NOW, 10) == DispatchResult(1, 0)
    assert harness.sink_records() == [event]


def test_evento_ilegivel_registra_chave_sem_payload(
    harness: OutboxHarness, caplog: pytest.LogCaptureFixture
) -> None:
    harness.put(evento("event"))
    _corromper(harness, "event", {"S": '{"actor":"segredo"}'})
    pk, sk = outbox_key("event")

    with caplog.at_level(logging.WARNING):
        harness.adapter.read_outbox_page(None, 10)

    assert f"outbox_event_unreadable pk={pk} sk={sk}" in caplog.messages
    assert "segredo" not in caplog.text


def test_log_json_de_evento_ilegivel_comeca_pelo_nome_filtrado_no_cloudwatch(
    harness: OutboxHarness, caplog: pytest.LogCaptureFixture
) -> None:
    harness.put(evento("event"))
    _corromper(harness, "event", {"S": "{}"})

    with caplog.at_level(logging.WARNING):
        harness.adapter.read_outbox_page(None, 10)

    (record,) = [item for item in caplog.records if "outbox_event" in item.getMessage()]
    assert json.loads(JsonLogFormatter("data-processor").format(record))["event"].startswith(
        "outbox_event_unreadable "
    )


def test_candidato_obsoleto_ilegivel_nao_conta_como_falha(harness: OutboxHarness) -> None:
    harness.stale_candidate("delivered")
    _corromper(harness, "stale", {"S": "{}"})

    assert dispatch_once(harness.adapter, harness.sink(), _NOW, 10) == DispatchResult(0, 0)


def test_erro_do_sdk_na_releitura_continua_subindo(harness: OutboxHarness) -> None:
    harness.put(evento("event"))
    key = item_key(*outbox_key("event"))

    def falhar(name: str, request: dict[str, Any]) -> None:
        if name == "get_item" and request["Key"] == key:
            raise ClientError({"Error": {"Code": "InternalServerError"}}, "GetItem")

    harness.sdk.before = falhar
    with pytest.raises(ClientError):
        dispatch_once(harness.adapter, harness.sink(), _NOW + timedelta(days=1), 10)
    harness.sdk.before = None
    assert harness.adapter.read_outbox_page(None, 10).expected is None


def _adulterar(harness: OutboxHarness, chave: str, **mudancas: Any) -> None:
    adulterado = evento(chave).model_copy(update=mudancas)
    _corromper(harness, chave, {"S": adulterado.model_dump_json()})


_NAO_CANONICOS = [
    pytest.param({"event_id": "outro"}, id="event_id_divergente_da_chave"),
    pytest.param({"created_at": _NOW + timedelta(seconds=5)}, id="created_at_divergente"),
]


@pytest.mark.parametrize("mudancas", _NAO_CANONICOS)
def test_evento_nao_canonico_conta_como_falha_e_registra_a_chave(
    harness: OutboxHarness, caplog: pytest.LogCaptureFixture, mudancas: dict[str, Any]
) -> None:
    harness.put(evento("event"))
    _adulterar(harness, "event", payload={"campo": "segredo"}, **mudancas)
    pk, sk = outbox_key("event")
    sink = harness.sink()

    with caplog.at_level(logging.WARNING):
        assert dispatch_once(harness.adapter, sink, _NOW, 10) == DispatchResult(0, 1)

    assert sink.attempts == []
    assert f"outbox_event_unreadable pk={pk} sk={sk}" in caplog.messages
    assert "segredo" not in caplog.text
    assert "outro" not in caplog.text


@pytest.mark.parametrize("mudancas", _NAO_CANONICOS)
def test_evento_nao_canonico_nao_bloqueia_o_sadio_da_pagina(
    harness: OutboxHarness, mudancas: dict[str, Any]
) -> None:
    harness.put(evento("event"))
    harness.put(evento("sadio", 1))
    _adulterar(harness, "event", **mudancas)
    sink = harness.sink()

    assert dispatch_once(harness.adapter, sink, _NOW, 10) == DispatchResult(1, 1)
    assert [event.event_id for event in sink.attempts] == ["sadio"]


@pytest.mark.parametrize("estado", ["ausente", "gsi6_mudado", "entregue"])
def test_candidato_obsoleto_contraditorio_fica_silencioso(
    harness: OutboxHarness, caplog: pytest.LogCaptureFixture, estado: str
) -> None:
    harness.put(evento("event"))
    _adulterar(harness, "event", event_id="outro")
    if estado == "entregue":
        _adulterar(harness, "event", event_id="outro", delivered_at=_NOW)
    key = item_key(*outbox_key("event"))

    def envelhecer(name: str, request: dict[str, Any]) -> None:
        if name != "get_item" or request["Key"] != key:
            return
        if estado == "ausente":
            harness.mutate(None, "event")
        elif estado == "gsi6_mudado":
            harness.mutate(evento("outro", 30), "event")

    harness.sdk.before = envelhecer
    with caplog.at_level(logging.WARNING):
        assert dispatch_once(harness.adapter, harness.sink(), _NOW, 10) == DispatchResult(0, 0)

    assert "outbox_event_unreadable" not in caplog.text


def test_chave_divergente_com_indice_coerente_conta_como_falha(harness: OutboxHarness) -> None:
    harness.put(evento("event"))
    _adulterar(harness, "event", event_id="outro")
    harness.client.update_item(
        TableName=_TABLE_NAME,
        Key=item_key(*outbox_key("event")),
        UpdateExpression="SET gsi6sk = :sk",
        ExpressionAttributeValues={":sk": {"S": f"{timestamp(_NOW)}#{key_component('outro')}"}},
    )
    sink = harness.sink()

    assert dispatch_once(harness.adapter, sink, _NOW, 10) == DispatchResult(0, 1)
    assert sink.attempts == []
