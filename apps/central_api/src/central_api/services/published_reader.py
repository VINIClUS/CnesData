"""Leitor único das publicações: run vigente, RunManifest e parquet conferido por sha256."""

from __future__ import annotations

import logging
from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from threading import Lock
from typing import TYPE_CHECKING, Any, Protocol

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

logger = logging.getLogger(__name__)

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
    """LRU de conteúdo imutável por (tenant, run, chave), limitado em bytes.

    Cada chave tem uma só carga em voo; quem chega durante ela espera o mesmo resultado ou erro.
    """

    def __init__(self, capacity_bytes: int = CACHE_CAPACITY_BYTES) -> None:
        self._capacity = capacity_bytes
        self._used = 0
        self._entries: OrderedDict[CacheKey, tuple[Any, int]] = OrderedDict()
        self._loading: dict[CacheKey, Future[Any]] = {}
        self._lock = Lock()

    def get_or_load(self, key: CacheKey, load: Callable[[], bytes]) -> bytes:
        """Returns: Conteúdo em cache ou o de load, que só é guardado se não levantar."""
        return self.get_or_build(key, load, len)

    def get_or_build[T](self, key: CacheKey, build: Callable[[], T], size: Callable[[T], int]) -> T:
        """Returns: Objeto imutável compartilhado; size informa os bytes que ele ocupa."""
        with self._lock:
            found = self._entries.get(key)
            if found is not None:
                self._entries.move_to_end(key)
                return found[0]
            own: Future[T] = Future()
            pending = self._loading.setdefault(key, own)
        if pending is not own:
            return pending.result()
        return self._build(key, build, size, own)

    def _build[T](
        self, key: CacheKey, build: Callable[[], T], size: Callable[[T], int], own: Future[T]
    ) -> T:
        try:
            value = build()
            measured = size(value)
        except BaseException as error:
            with self._lock:
                del self._loading[key]
            own.set_exception(error)
            raise
        with self._lock:
            self._store(key, value, measured)
            del self._loading[key]
        own.set_result(value)
        return value

    def _store(self, key: CacheKey, value: object, size: int) -> None:
        if size > self._capacity:
            logger.warning(
                "cache_entry_too_large tenant_id=%s run_id=%s size_bytes=%d capacity_bytes=%d",
                key[0],
                key[1],
                size,
                self._capacity,
            )
            return
        self._entries[key] = (value, size)
        self._used += size
        while self._used > self._capacity:
            _, (_, released) = self._entries.popitem(last=False)
            self._used -= released


def read_object(object_store: ObjectStorePort, key: str) -> bytes:
    with object_store.open(key) as stream:
        return stream.read()


def run_order(run: Run) -> tuple[datetime, str]:
    """Returns: Mesma ordem que decide o pointer dentro de uma competência."""
    return run.created_at, run.run_id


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
        latest: dict[str, Run] = {}
        for run in sorted(runs, key=run_order):
            wanted = competencia in (None, run.competencia) and run.dataset_name == dataset_name
            if wanted and run.state in PUBLISHED_STATES:
                latest[run.competencia] = run
        versions = {
            version.run_id: version
            for version in self._catalog.list_dataset_versions(tenant_id, dataset_name)
        }
        return tuple(
            _published(latest[competencia], versions)
            for competencia in sorted(latest, reverse=True)
        )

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
        self,
        publication: Publication,
        filename: str,
        columns: tuple[str, ...],
        optional: tuple[str, ...] = (),
    ) -> pl.DataFrame:
        """Args: filename: Arquivo de reconciliation/ do layout; columns: Colunas lidas;
            optional: Colunas de texto que viram nulo se o schema publicado não as tem.
        Returns: DataFrame só com as colunas pedidas.
        Raises: ServingUnavailable: Saída fora do manifest ou com sha256 divergente.
        """
        output = self._output(publication, filename)
        run = publication.run
        body = self._cache.get_or_load(
            (run.tenant_id, run.run_id, output.object_key), lambda: self._verified(output)
        )
        present = pl.read_parquet_schema(BytesIO(body)) if optional else {}
        known = [name for name in optional if name in present]
        frame = pl.read_parquet(BytesIO(body), columns=[*columns, *known])
        absent = (pl.lit(None, pl.String).alias(name) for name in optional if name not in present)
        return frame.with_columns(absent)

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
