"""Fontes das versões anteriores e tabela compartilhada pelos testes do semáforo."""

from __future__ import annotations

import io
import os
import subprocess
import tarfile
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.contracts.clock import MutableClock, _prepare_unit
from tests.integration.aws.conftest import _client, _create_table
from tests.integration.gate_versions._harness import (
    BASELINES,
    OCTOBER,
    ROOT,
    SOURCES,
    Peer,
    Shared,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path


@pytest.fixture(scope="module")
def sources(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    roots = {}
    for name, sha in BASELINES.items():
        archive = subprocess.run(  # noqa: S603
            ["git", "-C", str(ROOT), "archive", sha, *SOURCES],  # noqa: S607
            capture_output=True,
            check=False,
        )
        if archive.returncode != 0:
            pytest.fail(f"baseline_missing sha={sha} hint=fetch-depth:0")
        roots[name] = tmp_path_factory.mktemp(name)
        with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as bundle:
            bundle.extractall(roots[name], filter="data")
    return roots


@pytest.fixture(params=tuple(BASELINES))
def baseline(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
def shared(baseline: str, sources: dict[str, Path]) -> Iterator[Shared]:
    endpoint = os.getenv("DYNAMODB_ENDPOINT_URL", "http://127.0.0.1:18000")
    client = _client("dynamodb", endpoint)
    table = f"gate-versions-{uuid4().hex[:12]}"
    _create_table(client, table)
    peers: list[Peer] = []
    try:
        control = DynamoDBControlPlane(client, table, lambda: OCTOBER)
        _prepare_unit(control, MutableClock(OCTOBER))
        peers.extend(Peer(root, table, endpoint) for root in (sources[baseline], ROOT))
        yield Shared(client, table, control, endpoint, *peers)
    finally:
        _close_all(peers, lambda: client.delete_table(TableName=table))


def _close_all(peers: list[Peer], finish: Callable[[], object]) -> None:
    if not peers:
        finish()
        return
    try:
        peers[0].close()
    finally:
        _close_all(peers[1:], finish)
