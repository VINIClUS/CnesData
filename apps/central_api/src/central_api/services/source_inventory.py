"""Recebimento por fonte em uma competência e agentes do tenant."""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from central_api.services.published_reader import read_object
from central_api.services.run_history import READ_WORKERS
from cnes_contracts.manifests.raw import RawManifest, SnapshotMode

if TYPE_CHECKING:
    from central_api.services.published_reader import ImmutableCache
    from central_api.services.serving_entitlement import ServingWindow
    from cnes_domain.control_plane import Agent, RunDependency
    from cnes_domain.kernel import TenantId
    from cnes_domain.ports import ObjectStorePort
    from cnes_domain.source_catalog import SourceCatalog
    from cnes_infra.control_plane_store import RawHead

logger = logging.getLogger(__name__)


class InventoryCatalog(Protocol):
    def list_raw_heads(
        self, tenant_id: TenantId, competencia: str, sources: tuple[RunDependency, ...]
    ) -> tuple[RawHead, ...]: ...

    def list_agents(self, tenant_id: TenantId) -> tuple[Agent, ...]: ...


@dataclass(frozen=True, slots=True)
class SourceReceipt:
    dataset: str
    source: RunDependency
    present: bool
    head: RawHead | None
    rows: int | None


class SourceInventory:
    def __init__(
        self,
        catalog: InventoryCatalog,
        object_store: ObjectStorePort,
        cache: ImmutableCache,
        sources: SourceCatalog,
    ) -> None:
        self._catalog = catalog
        self._object_store = object_store
        self._cache = cache
        self._sources = tuple(
            (definition.pipeline_id, dependency)
            for definition in sources.definitions
            for dependency in definition.dependencies
        )

    def heads(self, tenant_id: TenantId, competencia: str) -> tuple[RawHead, ...]:
        """Returns: Último manifesto aceito de cada fonte do catálogo que já entregou."""
        sources = tuple(dependency for _, dependency in self._sources)
        return self._catalog.list_raw_heads(tenant_id, competencia, sources)

    def receipts(
        self, tenant_id: TenantId, heads: tuple[RawHead, ...], window: ServingWindow
    ) -> tuple[SourceReceipt, ...]:
        """Returns: Uma linha por fonte do catálogo; a vencida segue presente, sem detalhes."""
        visible = tuple(head for head in heads if window.allows(head.created_at))
        present = {(head.source_type, head.file_subtype) for head in heads}

        def count(head: RawHead) -> int | None:
            return self._rows(tenant_id, head)

        with ThreadPoolExecutor(READ_WORKERS) as pool:
            rows = tuple(pool.map(count, visible))
        received = {
            (head.source_type, head.file_subtype): (head, total)
            for head, total in zip(visible, rows, strict=True)
        }
        return tuple(
            SourceReceipt(
                dataset,
                source,
                (source.source_type, source.file_subtype) in present,
                *received.get((source.source_type, source.file_subtype), (None, None)),
            )
            for dataset, source in self._sources
        )

    def agents(self, tenant_id: TenantId) -> tuple[Agent, ...]:
        return self._catalog.list_agents(tenant_id)

    def _rows(self, tenant_id: TenantId, head: RawHead) -> int | None:
        key = (tenant_id, head.manifest_id, head.manifest_key)
        try:
            body = self._cache.get_or_load(
                key, lambda: read_object(self._object_store, head.manifest_key)
            )
            manifest = RawManifest.model_validate_json(body)
        except (BotoCoreError, ClientError, OSError, ValidationError) as error:
            logger.warning("source_rows_unavailable error=%s", type(error).__name__)
            return None
        if (manifest.tenant_id, manifest.manifest_id) != (tenant_id, head.manifest_id):
            logger.warning("source_rows_unavailable error=identity_mismatch")
            return None
        # A delta manifest counts only the changed rows, not the size of the source.
        return manifest.row_count if manifest.snapshot_mode is SnapshotMode.FULL else None
