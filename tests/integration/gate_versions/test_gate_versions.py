"""Semáforo e tentativas mensais operados por duas versões do código na mesma tabela."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tarfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest

from cnes_domain.environment_gate import ConsumeExecutionAttempt
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key, semaphore_key
from packages.cnes_infra.tests.contracts.clock import MutableClock, _prepare_unit, _reserve
from tests.integration.aws.conftest import _client, _create_table

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.dynamodb_local

_ROOT = Path(__file__).resolve().parents[3]
_PEER = Path(__file__).with_name("_peer.py")
_SOURCES = tuple(f"packages/{n}/src" for n in ("cnes_contracts", "cnes_domain", "cnes_infra"))
_PRE_837 = "ba6b18e340166675cf90f5065900d0f405730b24"
_PRE_848 = "e2fdabfc90daab63d62e2f65356785d20cc6284e"
_BASELINES = {"pre_837": _PRE_837, "pre_848": _PRE_848}
_OCTOBER = datetime(2026, 10, 31, 23, 59, 50, tzinfo=UTC)
_LATER = datetime(2026, 10, 31, 23, 59, 55, tzinfo=UTC)
_NOVEMBER = datetime(2026, 11, 1, 0, 0, 5, tzinfo=UTC)
# Past the permit lease and the absence grace: age alone must never release.
_NEXT_DAY = datetime(2026, 11, 2, 12, tzinfo=UTC)
_OTHER = "e" * 16
_RUN = "run-a"


class _Peer:
    def __init__(self, root: Path, table: str, endpoint: str) -> None:
        env = os.environ | {
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "DYNAMODB_ENDPOINT_URL": endpoint,
        }
        self._process = subprocess.Popen(  # noqa: S603
            [sys.executable, str(_PEER), str(root), table],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env=env,
            text=True,
        )
        self.traits: dict[str, bool] = self._read()

    def call(self, op: str, now: datetime, **arguments: object) -> Any:
        assert self._process.stdin is not None
        command = {"op": op, "now": now.isoformat(), **arguments}
        self._process.stdin.write(json.dumps(command) + "\n")
        self._process.stdin.flush()
        return self._read()

    def close(self) -> None:
        self._process.communicate(timeout=30)

    def _read(self) -> Any:
        assert self._process.stdout is not None
        line = self._process.stdout.readline()
        if not line:
            pytest.fail(f"peer_died returncode={self._process.wait(timeout=30)}")
        return json.loads(line)


@dataclass
class _Shared:
    """Tabela compartilhada, lida crua para não depender do decoder de nenhuma versão."""

    client: Any
    table: str
    control: DynamoDBControlPlane
    old: _Peer
    new: _Peer

    def semaphore(self) -> dict[str, str]:
        return self.item(semaphore_key("prod"))

    def held(self) -> bool:
        return "holder_dispatch_id" in self.semaphore()

    def month(self, period: str) -> tuple[int, set[str]]:
        item = self.item(attempts_key("prod", period))
        return int(item.get("attempts", "0")), set(item.get("dispatch_ids", ()))

    def next_dispatch(self, now: datetime) -> str:
        return _reserve(self.control, MutableClock(now), unit_ids=("unit-a",)).dispatch_id

    def item(self, key: tuple[str, str]) -> dict[str, Any]:
        response = self.client.get_item(
            TableName=self.table, Key=item_key(*key), ConsistentRead=True
        )
        return {name: next(iter(v.values())) for name, v in response.get("Item", {}).items()}


@pytest.fixture(scope="module")
def sources(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    roots = {}
    for name, sha in _BASELINES.items():
        archive = subprocess.run(  # noqa: S603
            ["git", "-C", str(_ROOT), "archive", sha, *_SOURCES],  # noqa: S607
            capture_output=True,
            check=False,
        )
        if archive.returncode != 0:
            pytest.fail(f"baseline_missing sha={sha} hint=fetch-depth:0")
        roots[name] = tmp_path_factory.mktemp(name)
        with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as bundle:
            bundle.extractall(roots[name], filter="data")
    return roots


@pytest.fixture(params=tuple(_BASELINES))
def baseline(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
def shared(baseline: str, sources: dict[str, Path]) -> Iterator[_Shared]:
    endpoint = os.getenv("DYNAMODB_ENDPOINT_URL", "http://127.0.0.1:18000")
    client = _client("dynamodb", endpoint)
    table = f"gate-versions-{uuid4().hex[:12]}"
    _create_table(client, table)
    control = DynamoDBControlPlane(client, table, lambda: _OCTOBER)
    _prepare_unit(control, MutableClock(_OCTOBER))
    peers: list[_Peer] = []
    try:
        peers.extend(_Peer(root, table, endpoint) for root in (sources[baseline], _ROOT))
        yield _Shared(client, table, control, *peers)
    finally:
        for peer in peers:
            peer.close()
        client.delete_table(TableName=table)


_DIRECTIONS = pytest.mark.parametrize(
    ("writer", "reader"), [("old", "new"), ("new", "old")], ids=["antiga_nova", "nova_antiga"]
)


def _send(peer: _Peer, now: datetime) -> str:
    admission = peer.call("admit", now, run=_RUN)
    token, version = admission["token"], admission["version"]
    assert peer.call("claim", now, run=_RUN, token=token, version=version) == "claimed"
    return str(token)


def _assert_held_against(peer: _Peer, shared: _Shared, now: datetime) -> None:
    before = shared.semaphore()
    peer.call("reconcile", now)
    assert peer.call("rival", now) == {"deferred": "permit_held"}
    assert shared.semaphore() == before


def test_versoes_carregadas_sao_as_esperadas(shared: _Shared, baseline: str) -> None:
    assert shared.new.traits == {"compensates": True, "refunds": True}
    assert shared.old.traits == {"compensates": baseline == "pre_848", "refunds": False}


@_DIRECTIONS
def test_permit_de_uma_versao_so_sai_com_execucao_encerrada(
    shared: _Shared, writer: str, reader: str
) -> None:
    sender, other = getattr(shared, writer), getattr(shared, reader)
    _send(sender, _OCTOBER)
    _assert_held_against(other, shared, _NEXT_DAY)

    sender.call("bind", _OCTOBER, run=_RUN, ref="exec-a")
    other.call("reconcile", _LATER, presence="RUNNING", ref="exec-a")
    _assert_held_against(other, shared, _NEXT_DAY)

    other.call("reconcile", _NOVEMBER, presence="TERMINAL", ref="exec-a")
    released = shared.semaphore()
    assert not shared.held()
    sender.call("reconcile", _NOVEMBER, presence="TERMINAL", ref="exec-a")
    assert shared.semaphore() == released
    assert shared.month("2026-10")[0] == 1
    assert shared.month("2026-11") == (0, set())


@_DIRECTIONS
def test_reserva_cancelada_por_uma_versao_nao_e_mais_enviada_pela_outra(
    shared: _Shared, writer: str, reader: str
) -> None:
    sender, other = getattr(shared, writer), getattr(shared, reader)
    admission = sender.call("admit", _OCTOBER, run=_RUN)

    other.call("reconcile", _LATER)

    assert not shared.held()
    assert sender.call("claim", _LATER, run=_RUN, **admission) == "deferred"
    assert shared.month("2026-10")[0] == 1


def test_recusa_da_versao_nova_volta_ao_mes_contado_uma_vez(shared: _Shared) -> None:
    other = ConsumeExecutionAttempt("prod", "2026-10", _OTHER, _OCTOBER)
    shared.control.consume_execution_attempt(other)
    token = _send(shared.new, _OCTOBER)
    shared.new.call("refuse", _LATER, run=_RUN)
    assert shared.semaphore()["attempt_period"] == "2026-10"

    shared.new.call("reconcile", _NOVEMBER)
    shared.old.call("reconcile", _NOVEMBER)
    shared.new.call("reconcile", _NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10") == (1, {_OTHER})
    assert shared.month("2026-11") == (0, set())
    assert shared.item(attempts_key("prod", "2026-10"))["refunded_token"] == token


@pytest.mark.parametrize("baseline", ["pre_837"])
def test_rollback_antes_das_recusas_retem_o_permit_marcado(shared: _Shared) -> None:
    _send(shared.new, _OCTOBER)
    shared.new.call("refuse", _LATER, run=_RUN)

    _assert_held_against(shared.old, shared, _NEXT_DAY)
    assert shared.old.call("admit", _NOVEMBER, run=_RUN) == {"deferred": "permit_held"}
    assert shared.semaphore()["start_state"] == "REFUSED"
    assert shared.month("2026-10")[0] == 1

    shared.new.call("reconcile", _NOVEMBER)
    shared.old.call("reconcile", _NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10") == (0, set())


@pytest.mark.parametrize("baseline", ["pre_848"])
@pytest.mark.parametrize("refuser", ["old", "new"])
def test_rollback_sem_devolucao_solta_sem_devolver_e_o_mes_antigo_nao_e_reusado(
    shared: _Shared, refuser: str
) -> None:
    _send(shared.new, _OCTOBER)
    shared.new.call("refuse", _LATER, run=_RUN)

    shared.old.call("reconcile", _LATER)
    shared.new.call("reconcile", _NOVEMBER)

    assert not shared.held()
    assert shared.semaphore()["attempt_period"] == "2026-10"
    assert shared.month("2026-10")[0] == 1

    dispatch_id = shared.next_dispatch(_NOVEMBER)
    _send(shared.old, _NOVEMBER)
    getattr(shared, refuser).call("refuse", _NOVEMBER, run=_RUN)
    shared.new.call("reconcile", _NOVEMBER)

    refunded = refuser == "new"
    assert not shared.held()
    assert "attempt_period" not in shared.semaphore()
    assert shared.month("2026-10")[0] == 1
    assert shared.month("2026-11") == ((0, set()) if refunded else (1, {dispatch_id}))


@pytest.mark.parametrize("baseline", ["pre_848"])
def test_recusa_da_versao_antiga_e_solta_pela_nova_sem_devolver(shared: _Shared) -> None:
    _send(shared.old, _OCTOBER)
    shared.old.call("refuse", _LATER, run=_RUN)
    assert "attempt_period" not in shared.semaphore()

    shared.new.call("reconcile", _NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10")[0] == 1
    assert "refunded_token" not in shared.item(attempts_key("prod", "2026-10"))


@_DIRECTIONS
def test_reentrada_depois_da_virada_devolve_so_o_mes_do_envio_recusado(
    shared: _Shared, writer: str, reader: str
) -> None:
    first, second = getattr(shared, writer), getattr(shared, reader)
    admission = first.call("admit", _OCTOBER, run=_RUN)
    assert second.call("admit", _NOVEMBER, run=_RUN) == admission
    assert shared.new.call("claim", _NOVEMBER, run=_RUN, **admission) == "claimed"
    assert shared.month("2026-11")[0] == 1

    shared.new.call("refuse", _NOVEMBER, run=_RUN)
    shared.new.call("reconcile", _NOVEMBER)
    shared.old.call("reconcile", _NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10")[0] == 1
    assert shared.month("2026-11") == (0, set())


@pytest.mark.parametrize("baseline", ["pre_848"])
def test_mes_deixado_no_semaforo_leva_a_devolucao_ao_mes_antigo(shared: _Shared) -> None:
    _send(shared.new, _OCTOBER)
    shared.new.call("refuse", _LATER, run=_RUN)
    shared.old.call("reconcile", _LATER)
    counted = shared.month("2026-10")[1]

    dispatch_id = shared.next_dispatch(_LATER)
    admission = shared.old.call("admit", _LATER, run=_RUN)
    assert shared.old.call("admit", _NOVEMBER, run=_RUN) == admission
    assert shared.old.call("claim", _NOVEMBER, run=_RUN, **admission) == "claimed"
    shared.old.call("refuse", _NOVEMBER, run=_RUN)
    shared.new.call("reconcile", _NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10") == (1, counted)
    assert shared.month("2026-11") == (1, {dispatch_id})
