"""Leituras do dashboard sob o entitlement e a retenção do serving."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from central_api.services.production import load_production, production_keys
from central_api.services.published_reader import ImmutableCache, PublishedReader
from central_api.services.run_history import RunCatalog, RunHistory
from central_api.services.source_inventory import InventoryCatalog, SourceInventory
from cnes_domain.source_catalog import build_source_catalog

if TYPE_CHECKING:
    from central_api.services.production import Production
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

    def production(self, request: ServingRequest, competencia: str) -> Production:
        """Returns: Produção da competência; publicação fora da retenção conta como ausente.

        Raises: ServingUnavailable: Entitlement, publicação inválida, ou todas as publicações da
            competência fora da retenção.
        """
        window = self._entitlement.window(request)
        found = self._reader.current_of(request.tenant_id, production_keys(competencia))
        newest = max(
            (item.published_at for (_, month), item in found.items() if month == competencia),
            default=None,
        )
        if newest is not None:
            self._entitlement.require(request, window, newest)
        self._entitlement.observe(request, None if newest is None else lambda: newest)
        allowed = {key: item for key, item in found.items() if window.allows(item.published_at)}
        return load_production(self._reader, competencia, allowed)
