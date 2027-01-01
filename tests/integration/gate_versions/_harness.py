"""Processos das duas versões e leitura crua da tabela que elas compartilham."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from queue import Empty, Queue
from threading import Thread
from typing import TYPE_CHECKING, Any

import pytest

from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key, semaphore_key
from packages.cnes_infra.tests.contracts.clock import MutableClock, _reserve

if TYPE_CHECKING:
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

ROOT = Path(__file__).resolve().parents[3]
_PEER = Path(__file__).with_name("_peer.py")
SOURCES = tuple(f"packages/{n}/src" for n in ("cnes_contracts", "cnes_domain", "cnes_infra"))
_PRE_837 = "ba6b18e340166675cf90f5065900d0f405730b24"
_PRE_848 = "e2fdabfc90daab63d62e2f65356785d20cc6284e"
BASELINES = {"pre_837": _PRE_837, "pre_848": _PRE_848}
OCTOBER = datetime(2026, 10, 31, 23, 59, 50, tzinfo=UTC)
LATER = datetime(2026, 10, 31, 23, 59, 55, tzinfo=UTC)
NOVEMBER = datetime(2026, 11, 1, 0, 0, 5, tzinfo=UTC)
# Past the permit lease and the absence grace: age alone must never release.
NEXT_DAY = datetime(2026, 11, 2, 12, tzinfo=UTC)
OTHER = "e" * 16
RUN = "run-a"
_TIMEOUT_SECONDS = 60


class Peer:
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
        self._lines: Queue[str] = Queue()
        Thread(target=self._pump, daemon=True).start()
        try:
            self.traits: dict[str, bool] = self._read()
        except BaseException:
            self._process.kill()
            raise

    def call(self, op: str, now: datetime, **arguments: object) -> Any:
        assert self._process.stdin is not None
        command = {"op": op, "now": now.isoformat(), **arguments}
        self._process.stdin.write(json.dumps(command) + "\n")
        self._process.stdin.flush()
        return self._read()

    def close(self) -> None:
        assert self._process.stdin is not None
        self._process.stdin.close()
        try:
            self._process.wait(timeout=_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            self._process.kill()
            self._process.wait()
            raise

    def _pump(self) -> None:
        assert self._process.stdout is not None
        for line in self._process.stdout:
            self._lines.put(line)
        self._lines.put("")

    def _read(self) -> Any:
        try:
            line = self._lines.get(timeout=_TIMEOUT_SECONDS)
        except Empty:
            self._process.kill()
            pytest.fail(f"peer_timeout seconds={_TIMEOUT_SECONDS}")
        if not line:
            pytest.fail(f"peer_died returncode={self._process.wait(timeout=_TIMEOUT_SECONDS)}")
        return json.loads(line)


@dataclass
class Shared:
    """Tabela compartilhada, lida crua para não depender do decoder de nenhuma versão."""

    client: Any
    table: str
    control: DynamoDBControlPlane
    endpoint: str
    old: Peer
    new: Peer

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


DIRECTIONS = pytest.mark.parametrize(
    ("writer", "reader"), [("old", "new"), ("new", "old")], ids=["antiga_nova", "nova_antiga"]
)


def send(peer: Peer, now: datetime) -> str:
    admission = peer.call("admit", now, run=RUN)
    token, version = admission["token"], admission["version"]
    assert peer.call("claim", now, run=RUN, token=token, version=version) == "claimed"
    return str(token)


def assert_held_against(peer: Peer, shared: Shared, now: datetime) -> None:
    before = shared.semaphore()
    peer.call("reconcile", now)
    assert peer.call("rival", now) == {"deferred": "permit_held"}
    assert shared.semaphore() == before
