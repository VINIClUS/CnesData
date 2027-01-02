"""Leitor único das publicações: run vigente, RunManifest e parquet conferido por sha256."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from threading import Lock
from typing import TYPE_CHECKING, Protocol

import polars as pl
from pydantic import ValidationError

from central_api.services.serving_access import ServingUnavailable
from cnes_contracts.manifests.outputs import RunManifest
from cnes_domain.control_plane import RunState

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from cnes_contracts.manifests.outputs import OutputManifest
    from cnes_domain.control_plane import DatasetVersion, Run
    from cnes_domain.kernel import TenantId
    from cnes_domain.ports import ObjectStorePort

PUBLISHED_STATES = frozenset({RunState.PUBLISHED, RunState.PUBLISHED_DEGRADED})
CACHE_CAPACITY_BYTES = 64 * 1024 * 1024

type CacheKey = tuple[TenantId, str, str]


class PublicationCatalog(Protocol):
    def list_runs(self, tenant_id: TenantId) -> tuple[Run, ...]: ...

    def list_dataset_versions(
        self, tenant_id: TenantId, dataset_name: str | None = None
    ) -> tuple[DatasetVersion, ...]: ...


@dataclass(frozen=True, slots=True)
class Publication:
    run: Run
    version: DatasetVersion

    @property
    def published_at(self) -> datetime:
        return self.version.created_at


class ImmutableCache:
    """LRU de conteúdo imutável por (tenant, run, chave), limitado em bytes."""

    def __init__(self, capacity_bytes: int = CACHE_CAPACITY_BYTES) -> None:
        self._capacity = capacity_bytes
        self._used = 0
        self._entries: OrderedDict[CacheKey, bytes] = OrderedDict()
        self._lock = Lock()

    def get_or_load(self, key: CacheKey, load: Callable[[], bytes]) -> bytes:
        """Returns: Conteúdo em cache ou o de load, que só é guardado se não levantar."""
        with self._lock:
            found = self._entries.get(key)
            if found is not None:
                self._entries.move_to_end(key)
                return found
        body = load()
        self._store(key, body)
        return body

    def _store(self, key: CacheKey, body: bytes) -> None:
        if len(body) > self._capacity:
            return
        with self._lock:
            self._used += len(body) - len(self._entries.pop(key, b""))
            self._entries[key] = body
            while self._used > self._capacity:
                oldest = next(iter(self._entries))
                self._used -= len(self._entries.pop(oldest))


def read_object(object_store: ObjectStorePort, key: str) -> bytes:
    with object_store.open(key) as stream:
        return stream.read()


def run_order(run: Run) -> tuple[datetime, str]:
    """Returns: Mesma ordem que decide o pointer dentro de uma competência."""
    return run.created_at, run.run_id


def _latest_published(runs: tuple[Run, ...]) -> dict[tuple[str, str], Run]:
    return {
        (run.dataset_name, run.competencia): run
        for run in sorted(runs, key=run_order)
        if run.state in PUBLISHED_STATES
    }


def _published(run: Run, versions: dict[str, DatasetVersion]) -> Publication:
    version = versions.get(run.run_id)
    if version is None:
        raise ServingUnavailable("active_version_missing")
    return Publication(run, version)


class PublishedReader:
    def __init__(
        self, catalog: PublicationCatalog, object_store: ObjectStorePort, cache: ImmutableCache
    ) -> None:
        self._catalog = catalog
        self._object_store = object_store
        self._cache = cache

    def current(
        self, tenant_id: TenantId, dataset_name: str, competencia: str | None = None
    ) -> tuple[Publication, ...]:
        """Returns: Publicação vigente da competência, ou de todas, da mais nova em diante.

        Raises: ServingUnavailable: active_version_missing se o run publicado não tem versão.
        """
        # Runs first: a run seen as published already has its version, written with it.
        runs = self._catalog.list_runs(tenant_id)
        latest = {
            month: run
            for (dataset, month), run in _latest_published(runs).items()
            if dataset == dataset_name and competencia in (None, month)
        }
        versions = {
            version.run_id: version
            for version in self._catalog.list_dataset_versions(tenant_id, dataset_name)
        }
        return tuple(
            _published(latest[competencia], versions)
            for competencia in sorted(latest, reverse=True)
        )

    def current_of(
        self, tenant_id: TenantId, keys: frozenset[tuple[str, str]]
    ) -> dict[tuple[str, str], Publication]:
        """Args: keys: Pares (dataset, competência) procurados.
        Returns: Publicação vigente de cada par que tem uma, com as mesmas duas consultas.
        Raises: ServingUnavailable: active_version_missing se o run publicado não tem versão.
        """
        latest = _latest_published(self._catalog.list_runs(tenant_id))
        versions = {
            version.run_id: version for version in self._catalog.list_dataset_versions(tenant_id)
        }
        return {key: _published(latest[key], versions) for key in sorted(keys & latest.keys())}

    def manifest(self, publication: Publication) -> RunManifest:
        """Returns: RunManifest da publicação, com a identidade conferida.

        Raises: ServingUnavailable: run_manifest_invalid ou manifest_identity_mismatch.
        """
        run = publication.run
        key = publication.version.run_manifest_key
        body = self._cache.get_or_load(
            (run.tenant_id, run.run_id, key), lambda: read_object(self._object_store, key)
        )
        try:
            manifest = RunManifest.model_validate_json(body)
        except ValidationError as error:
            raise ServingUnavailable("run_manifest_invalid") from error
        expected = (run.tenant_id, run.dataset_name, run.run_id, run.competencia)
        actual = (
            manifest.tenant_id,
            manifest.dataset_name,
            manifest.run_id,
            manifest.competencia,
        )
        if actual != expected:
            raise ServingUnavailable("manifest_identity_mismatch")
        return manifest

    def read_parquet(
        self, publication: Publication, filename: str, columns: tuple[str, ...]
    ) -> pl.DataFrame:
        """Args: filename: Arquivo de reconciliation/ do layout; columns: Colunas lidas.
        Returns: DataFrame só com as colunas pedidas.
        Raises: ServingUnavailable: Saída fora do manifest ou com sha256 divergente.
        """
        output = self._output(publication, filename)
        run = publication.run
        body = self._cache.get_or_load(
            (run.tenant_id, run.run_id, output.object_key), lambda: self._verified(output)
        )
        return pl.read_parquet(BytesIO(body), columns=list(columns))

    def _output(self, publication: Publication, filename: str) -> OutputManifest:
        for output in self.manifest(publication).outputs:
            if output.layer == "reconciliation" and output.object_key.endswith(f"/{filename}"):
                return output
        raise ServingUnavailable("published_output_missing")

    def _verified(self, output: OutputManifest) -> bytes:
        body = read_object(self._object_store, output.object_key)
        if sha256(body).hexdigest() != output.object_sha256:
            raise ServingUnavailable("published_object_mismatch")
        return body
