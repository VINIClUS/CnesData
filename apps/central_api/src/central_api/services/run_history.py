"""Últimas execuções do tenant com volume por fonte e códigos de erro."""

from __future__ import annotations

import json
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from botocore.exceptions import BotoCoreError, ClientError

from central_api.services.published_reader import (
    PUBLISHED_STATES,
    Publication,
    PublicationCatalog,
    run_order,
)
from central_api.services.serving_access import ServingUnavailable
from cnes_domain.control_plane import RunState

if TYPE_CHECKING:
    from datetime import datetime

    from central_api.services.published_reader import ImmutableCache, PublishedReader
    from central_api.services.serving_entitlement import ServingWindow
    from cnes_domain.control_plane import DatasetVersion, Run, RunUnit
    from cnes_domain.kernel import TenantId
    from cnes_domain.source_catalog import SourceCatalog

logger = logging.getLogger(__name__)

# Below the default boto3 pool of 10 connections, which other requests share.
READ_WORKERS = 8
# Units only change while the run is PROCESSING or being canceled.
_FINISHED = frozenset({RunState.PUBLISHED_DEGRADED, RunState.FAILED, RunState.CANCELED})
_WITHOUT_ERRORS = frozenset({RunState.PLANNED, RunState.WAITING_INPUTS, RunState.PUBLISHED})


class RunCatalog(PublicationCatalog, Protocol):
    def list_run_units(self, tenant_id: TenantId, run_id: str) -> tuple[RunUnit, ...]: ...


@dataclass(frozen=True, slots=True)
class SourceVolume:
    source_type: str
    file_subtype: str
    rows: int


@dataclass(frozen=True, slots=True)
class RunSummary:
    run: Run
    published_at: datetime | None
    volumes: tuple[SourceVolume, ...] | None
    error_codes: tuple[str, ...]


def _anchor(run: Run, versions: dict[str, DatasetVersion]) -> datetime:
    version = versions.get(run.run_id)
    return run.created_at if version is None else version.created_at


class RunHistory:
    def __init__(
        self,
        catalog: RunCatalog,
        reader: PublishedReader,
        cache: ImmutableCache,
        sources: SourceCatalog,
    ) -> None:
        self._catalog = catalog
        self._reader = reader
        self._cache = cache
        # The first normalized file holds the data; the others hold quality issues.
        self._data_files = {
            layout.normalized_filenames[0]: (layout.source_type, layout.file_subtype)
            for definition in sources.definitions
            for layout in definition.layout.normalized
        }

    def latest(
        self, tenant_id: TenantId, window: ServingWindow, limit: int
    ) -> tuple[RunSummary, ...]:
        """Returns: Até limit execuções dentro da janela, da mais nova para a mais antiga."""
        runs = self._catalog.list_runs(tenant_id)
        versions = {
            version.run_id: version for version in self._catalog.list_dataset_versions(tenant_id)
        }
        visible = [run for run in runs if window.allows(_anchor(run, versions))]
        page = sorted(visible, key=run_order, reverse=True)[:limit]

        def summary(run: Run) -> RunSummary:
            return self._summary(run, versions.get(run.run_id))

        with ThreadPoolExecutor(READ_WORKERS) as pool:
            return tuple(pool.map(summary, page))

    def _summary(self, run: Run, version: DatasetVersion | None) -> RunSummary:
        if version is None or run.state not in PUBLISHED_STATES:
            return RunSummary(run, None, None, self._error_codes(run))
        volumes = self._volumes(Publication(run, version))
        return RunSummary(run, version.created_at, volumes, self._error_codes(run))

    def _volumes(self, publication: Publication) -> tuple[SourceVolume, ...] | None:
        try:
            outputs = self._reader.manifest(publication).outputs
        except (ServingUnavailable, BotoCoreError, ClientError, OSError) as error:
            logger.warning(
                "run_volume_unavailable run_id=%s error=%s",
                publication.run.run_id,
                type(error).__name__,
            )
            return None
        return tuple(
            SourceVolume(*self._data_files[name], output.row_count)
            for output in outputs
            if (name := output.object_key.rsplit("/", 1)[-1]) in self._data_files
        )

    def _error_codes(self, run: Run) -> tuple[str, ...]:
        if run.state in _WITHOUT_ERRORS:
            return ()
        if run.state not in _FINISHED:
            return self._read_error_codes(run)
        body = self._cache.get_or_load(
            (run.tenant_id, run.run_id, "error_codes"),
            lambda: json.dumps(self._read_error_codes(run)).encode(),
        )
        return tuple(json.loads(body))

    def _read_error_codes(self, run: Run) -> tuple[str, ...]:
        units = self._catalog.list_run_units(run.tenant_id, run.run_id)
        return tuple(sorted({unit.error_code for unit in units if unit.error_code}))
