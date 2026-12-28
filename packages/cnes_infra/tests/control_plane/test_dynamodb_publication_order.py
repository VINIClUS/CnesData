"""Ordem de publicação: uma run mais antiga nunca toma o pointer de uma mais nova."""

import logging
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest

from cnes_domain.control_plane.commands import PublishDataset
from cnes_domain.control_plane.entities import DatasetPointer, Run
from cnes_domain.control_plane.enums import RunState
from cnes_domain.control_plane.errors import Conflict
from cnes_infra.control_plane.dynamodb_keys import (
    item_key,
    pointer_key,
    run_entity_key,
    version_key,
)
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.aws_backend import open_dynamodb_plane
from packages.cnes_infra.tests.contracts.clock import _NOW, _TENANT, MutableClock, _event, _run
from packages.cnes_infra.tests.contracts.control_plane_contract import _publish
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import (
    _TABLE_NAME,
    ClientSpy,
    _lose_transaction_response,
)

_HOUR = timedelta(hours=1)
_WINNER = _run("run-m", RunState.PUBLISHING).model_copy(update={"created_at": _NOW})
_OLDER = [
    pytest.param({"run_id": "run-z", "competencia": "2026-06"}, id="competencia-menor"),
    pytest.param(
        {"run_id": "run-z", "competencia": "2026-06", "created_at": _NOW + _HOUR},
        id="competencia-menor-criada-depois",
    ),
    pytest.param({"run_id": "run-z", "created_at": _NOW - _HOUR}, id="criada-antes"),
    pytest.param({"run_id": "run-a"}, id="empate-por-run-id"),
]
_NEWER = [
    pytest.param(
        {"run_id": "run-a", "competencia": "2026-08", "created_at": _NOW - _HOUR},
        id="competencia-maior-criada-antes",
    ),
    pytest.param({"run_id": "run-a", "created_at": _NOW + _HOUR}, id="retificacao"),
    pytest.param({"run_id": "run-z"}, id="empate-por-run-id"),
]


@pytest.fixture
def clock() -> MutableClock:
    return MutableClock(_NOW)


@pytest.fixture
def adapter(clock: MutableClock) -> Iterator[DynamoDBControlPlane]:
    with open_dynamodb_plane(clock.now) as plane:
        yield plane


def _seed(adapter: DynamoDBControlPlane, **changes: Any) -> Run:
    run = _WINNER.model_copy(update=changes)
    adapter.put_run(run)
    return run


def _command(run: Run, expected: str | None, degraded: bool = False) -> PublishDataset:
    base = _publish(run.run_id, f"published-{run.run_id}", expected, degraded)
    key = f"reconciliation/{_TENANT}/{run.competencia}/{run.run_id}/run-manifest.json"
    return base.model_copy(
        update={"version": base.version.model_copy(update={"run_manifest_key": key})}
    )


def _publish_winner(adapter: DynamoDBControlPlane, expected: str | None = None) -> DatasetPointer:
    return adapter.publish_dataset(_command(_seed(adapter), expected))


def _delete(adapter: DynamoDBControlPlane, key: tuple[str, str]) -> None:
    adapter._client.delete_item(TableName=_TABLE_NAME, Key=item_key(*key))


def _state(adapter: DynamoDBControlPlane, run_id: str) -> RunState:
    run = adapter.get_run(_TENANT, run_id)
    assert run is not None
    return run.state


def _events(adapter: DynamoDBControlPlane, command: PublishDataset) -> int:
    return adapter.read_outbox_page(None, 100).events.count(command.event)


def _assert_untouched(
    adapter: DynamoDBControlPlane, command: PublishDataset, pointer: DatasetPointer | None
) -> None:
    assert adapter.get_dataset_pointer(_TENANT, "gold") == pointer
    assert adapter.get_dataset_version(_TENANT, "gold", command.version.version_id) is None
    assert _state(adapter, command.version.run_id) is RunState.PUBLISHING
    assert _events(adapter, command) == 0


@pytest.mark.parametrize("changes", _OLDER)
def test_run_superada_publica_sem_mover_o_pointer(
    adapter: DynamoDBControlPlane, clock: MutableClock, changes: dict[str, Any]
) -> None:
    winner = _publish_winner(adapter)
    command = _command(_seed(adapter, **changes), "run-m")
    clock.advance(_HOUR)

    result = adapter.publish_dataset(command)

    assert result == winner
    assert adapter.get_dataset_pointer(_TENANT, "gold") == winner
    version_id = command.version.version_id
    assert adapter.get_dataset_version(_TENANT, "gold", version_id) == command.version
    assert _state(adapter, version_id) is RunState.PUBLISHED
    assert _events(adapter, command) == 1


@pytest.mark.parametrize("changes", _NEWER)
def test_run_mais_nova_move_o_pointer(
    adapter: DynamoDBControlPlane, changes: dict[str, Any]
) -> None:
    _publish_winner(adapter)
    command = _command(_seed(adapter, **changes), "run-m")

    result = adapter.publish_dataset(command)

    assert result.version_id == command.version.version_id
    assert adapter.get_dataset_pointer(_TENANT, "gold") == result


def test_primeira_publicacao_cria_o_pointer(adapter: DynamoDBControlPlane) -> None:
    pointer = _publish_winner(adapter)

    assert pointer.version_id == "run-m"
    assert adapter.get_dataset_pointer(_TENANT, "gold") == pointer


def test_run_superada_degradada_termina_degradada(adapter: DynamoDBControlPlane) -> None:
    winner = _publish_winner(adapter)
    command = _command(_seed(adapter, run_id="run-a"), "run-m", degraded=True)

    assert adapter.publish_dataset(command) == winner

    run = adapter.get_run(_TENANT, "run-a")
    assert run is not None
    assert (run.state, run.missing_sources) == (RunState.PUBLISHED_DEGRADED, ("CNES/ST",))


def test_run_superada_condiciona_a_transacao_ao_pointer_lido(
    adapter: DynamoDBControlPlane,
) -> None:
    _publish_winner(adapter)
    command = _command(_seed(adapter, run_id="run-a"), "run-m")
    adapter._client = spy = ClientSpy(adapter._client)

    adapter.publish_dataset(command)

    key = item_key(*pointer_key(_TENANT, "gold", "current"))
    checks = [
        action["ConditionCheck"] for action in spy.transactions[0] if "ConditionCheck" in action
    ]
    assert [check["Key"] for check in checks] == [key]


def test_corrida_em_que_a_mais_nova_publica_antes_nao_regride(
    adapter: DynamoDBControlPlane, clock: MutableClock
) -> None:
    base = _publish_winner(adapter)
    late = _command(_seed(adapter, run_id="run-n"), "run-m")
    newest = _command(_seed(adapter, run_id="run-z"), "run-m")
    client = adapter._client
    contender = DynamoDBControlPlane(client, _TABLE_NAME, clock.now)
    adapter._client = ClientSpy(
        client, before_transaction=lambda _: contender.publish_dataset(newest)
    )

    with pytest.raises(Conflict, match="transaction_conflict"):
        adapter.publish_dataset(late)

    adapter._client = client
    winner = adapter.get_dataset_pointer(_TENANT, "gold")
    assert winner is not None
    assert (base.version_id, winner.version_id) == ("run-m", "run-z")
    _assert_untouched(adapter, late, winner)
    retried = late.model_copy(update={"expected_version_id": "run-z"})
    assert adapter.publish_dataset(retried) == winner
    assert _state(adapter, "run-n") is RunState.PUBLISHED


def test_corrida_em_que_o_pointer_avanca_durante_a_superada_vira_conflito(
    adapter: DynamoDBControlPlane, clock: MutableClock
) -> None:
    _publish_winner(adapter)
    superseded = _command(_seed(adapter, run_id="run-a"), "run-m")
    newest = _command(_seed(adapter, run_id="run-z"), "run-m")
    client = adapter._client
    contender = DynamoDBControlPlane(client, _TABLE_NAME, clock.now)
    adapter._client = ClientSpy(
        client, before_transaction=lambda _: contender.publish_dataset(newest)
    )

    with pytest.raises(Conflict, match="transaction_conflict"):
        adapter.publish_dataset(superseded)

    adapter._client = client
    _assert_untouched(adapter, superseded, adapter.get_dataset_pointer(_TENANT, "gold"))


def test_corrida_em_que_a_superada_publica_antes_nao_bloqueia_a_mais_nova(
    adapter: DynamoDBControlPlane, clock: MutableClock
) -> None:
    _publish_winner(adapter)
    superseded = _command(_seed(adapter, run_id="run-a"), "run-m")
    newest = _command(_seed(adapter, run_id="run-z"), "run-m")
    client = adapter._client
    contender = DynamoDBControlPlane(client, _TABLE_NAME, clock.now)
    adapter._client = ClientSpy(
        client, before_transaction=lambda _: contender.publish_dataset(superseded)
    )

    assert adapter.publish_dataset(newest).version_id == "run-z"
    assert _state(adapter, "run-a") is RunState.PUBLISHED


def test_resposta_perdida_da_superada_e_replay(adapter: DynamoDBControlPlane) -> None:
    winner = _publish_winner(adapter)
    command = _command(_seed(adapter, run_id="run-a"), "run-m")
    client = adapter._client
    adapter._client = ClientSpy(client, after_transaction=_lose_transaction_response)

    assert adapter.publish_dataset(command) == winner

    adapter._client = client
    assert adapter.publish_dataset(command) == winner
    assert _events(adapter, command) == 1


def test_replay_de_publicacao_ja_ultrapassada_devolve_o_pointer_atual(
    adapter: DynamoDBControlPlane,
) -> None:
    first = _command(_seed(adapter), None)
    adapter.publish_dataset(first)
    newest = adapter.publish_dataset(_command(_seed(adapter, run_id="run-z"), "run-m"))

    assert adapter.publish_dataset(first) == newest
    assert _events(adapter, first) == 1


def _divergences(command: PublishDataset) -> dict[str, PublishDataset]:
    later = command.version.model_copy(update={"created_at": _NOW + _HOUR})
    other = _event("other-event", aggregate_id=command.version.run_id)
    degraded = {"final_state": RunState.PUBLISHED_DEGRADED, "missing_sources": ("CNES/ST",)}
    return {
        "version": command.model_copy(update={"version": later}),
        "event": command.model_copy(update={"event": other}),
        "state": command.model_copy(update=degraded),
        "pointer": command.model_copy(update={"pointer_name": "candidate"}),
    }


@pytest.mark.parametrize("field", ["version", "event", "state", "pointer"])
def test_replay_divergente_da_superada_e_recusado(
    adapter: DynamoDBControlPlane, field: str
) -> None:
    _publish_winner(adapter)
    command = _command(_seed(adapter, run_id="run-a"), "run-m")
    adapter.publish_dataset(command)

    with pytest.raises(Conflict, match="publication_replay_conflict"):
        adapter.publish_dataset(_divergences(command)[field])


def test_replay_degradado_com_outras_fontes_ausentes_e_recusado(
    adapter: DynamoDBControlPlane,
) -> None:
    _publish_winner(adapter)
    command = _command(_seed(adapter, run_id="run-a"), "run-m", degraded=True)
    adapter.publish_dataset(command)

    with pytest.raises(Conflict, match="publication_replay_conflict"):
        adapter.publish_dataset(command.model_copy(update={"missing_sources": ("SIHD/AIH",)}))


def test_superada_registra_uma_linha_de_log(
    adapter: DynamoDBControlPlane, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    _publish_winner(adapter)
    command = _command(_seed(adapter, run_id="run-a"), "run-m")

    adapter.publish_dataset(command)
    adapter.publish_dataset(command)

    lines = [m for m in caplog.messages if m.startswith("dataset_publication_superseded")]
    assert lines == [
        f"dataset_publication_superseded tenant_id={_TENANT} dataset_name=gold run_id=run-a"
        " pointer_version_id=run-m"
    ]


@pytest.mark.parametrize(
    ("changes", "active"),
    [
        ({"run_id": "run-z", "competencia": "2026-06"}, "run-m"),
        ({"run_id": "run-a", "competencia": "2026-08"}, "run-a"),
        ({"run_id": "run-a", "created_at": _NOW + _HOUR}, "run-a"),
    ],
)
def test_sem_a_run_vencedora_a_ordem_vem_da_versao(
    adapter: DynamoDBControlPlane, changes: dict[str, Any], active: str
) -> None:
    _publish_winner(adapter)
    _delete(adapter, run_entity_key(_TENANT, "run-m"))

    assert (
        adapter.publish_dataset(_command(_seed(adapter, **changes), "run-m")).version_id == active
    )


def test_ordem_indeterminada_sem_a_run_vencedora_vira_conflito(
    adapter: DynamoDBControlPlane,
) -> None:
    winner = _publish_winner(adapter)
    _delete(adapter, run_entity_key(_TENANT, "run-m"))
    command = _command(_seed(adapter, run_id="run-z"), "run-m")

    with pytest.raises(Conflict, match="pointer_order_unknown"):
        adapter.publish_dataset(command)

    _assert_untouched(adapter, command, winner)


def test_pointer_para_versao_ausente_e_reparado_com_aviso(
    adapter: DynamoDBControlPlane, caplog: pytest.LogCaptureFixture
) -> None:
    _publish_winner(adapter)
    _delete(adapter, version_key(_TENANT, "gold", "run-m"))
    command = _command(_seed(adapter, run_id="run-a"), "run-m")

    assert adapter.publish_dataset(command).version_id == "run-a"
    assert any(m.startswith("dataset_pointer_version_missing") for m in caplog.messages)
