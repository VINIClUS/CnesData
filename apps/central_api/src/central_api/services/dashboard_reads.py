"""Leituras do dashboard sob o entitlement e a retenção do serving."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from central_api.services.assignments import CNES_DATASET, load_assignments
from central_api.services.published_reader import ImmutableCache, PublishedReader
from central_api.services.run_history import RunCatalog, RunHistory
from central_api.services.source_inventory import InventoryCatalog, SourceInventory
from cnes_domain.source_catalog import build_source_catalog

if TYPE_CHECKING:
    from datetime import datetime

    from central_api.services.assignments import PublishedAssignments
    from central_api.services.published_reader import Publication
    from central_api.services.run_history import RunSummary
    from central_api.services.serving_entitlement import ServingEntitlement
    from central_api.services.source_inventory import SourceReceipt
    from cnes_domain.control_plane import Agent
    from cnes_domain.ports import ObjectStorePort, ServingRequest


class DashboardCatalog(RunCatalog, InventoryCatalog, Protocol):
    pass


@dataclass(frozen=True, slots=True)
class SourcesSnapshot:
    receipts: tuple[SourceReceipt, ...]
    agents: tuple[Agent, ...]


class DashboardReads:
    def __init__(
        self,
        catalog: DashboardCatalog,
        object_store: ObjectStorePort,
        entitlement: ServingEntitlement,
        cache: ImmutableCache | None = None,
    ) -> None:
        shared = cache or ImmutableCache()
        sources = build_source_catalog()
        self._entitlement = entitlement
        self._cache = shared
        self._reader = PublishedReader(catalog, object_store, shared)
        self._history = RunHistory(catalog, self._reader, shared, sources)
        self._inventory = SourceInventory(catalog, object_store, shared, sources)

    def competences(self, request: ServingRequest) -> tuple[Publication, ...]:
        """Returns: Publicações vigentes dentro da retenção, da competência mais nova em diante.

        Raises: ServingUnavailable: Entitlement ou versão publicada indisponível.
        """
        window = self._entitlement.window(request)
        self._entitlement.observe(request)
        current = self._reader.current(request.tenant_id, request.dataset_name)
        return tuple(item for item in current if window.allows(item.published_at))

    def assignments(self, request: ServingRequest, competencia: str) -> PublishedAssignments | None:
        """Returns: Vínculos da publicação vigente, ou nulo se a competência não tem uma.

        Raises: ServingUnavailable: Entitlement, retenção ou publicação inválida.
        """
        window = self._entitlement.window(request)
        current = self._reader.current(request.tenant_id, CNES_DATASET, competencia)
        publication = next(iter(current), None)
        if publication is not None:
            self._entitlement.require(request, window, publication.published_at)
        self._entitlement.observe(
            request, None if publication is None else lambda: publication.published_at
        )
        if publication is None:
            return None
        return load_assignments(self._reader, self._cache, publication)

    def receipts(self, assignments: PublishedAssignments) -> dict[str, datetime]:
        """Returns: Instante do envio de cada fonte que a publicação usou."""
        return self._inventory.run_receipts(assignments.publication.run)

    def runs(self, request: ServingRequest, limit: int) -> tuple[RunSummary, ...]:
        """Returns: Últimas execuções dentro da retenção, da mais nova em diante.

        Raises: ServingUnavailable: Entitlement indisponível ou negado.
        """
        window = self._entitlement.window(request)
        self._entitlement.observe(request)
        return self._history.latest(request.tenant_id, window, limit)

    def sources(self, request: ServingRequest, competencia: str) -> SourcesSnapshot:
        """Returns: Fontes do catálogo na competência e agentes do tenant.

        Raises: ServingUnavailable: Entitlement, ou todos os recebimentos fora da retenção.
        """
        window = self._entitlement.window(request)
        heads = self._inventory.heads(request.tenant_id, competencia)
        newest = max((head.created_at for head in heads), default=None)
        if newest is not None:
            self._entitlement.require(request, window, newest)
        self._entitlement.observe(request, None if newest is None else lambda: newest)
        receipts = self._inventory.receipts(request.tenant_id, heads, window)
        return SourcesSnapshot(receipts, self._inventory.agents(request.tenant_id))
