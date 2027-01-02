"""Listagens por tenant na tabela base, para as leituras do dashboard."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError

from cnes_domain.control_plane import Agent, DatasetVersion, Run
from cnes_infra.control_plane import (
    decode_model,
    item_key,
    key_component,
    payload,
    query_partition,
    raw_partition,
    tenant_partition,
    transaction_conflict,
)
from cnes_infra.control_plane_store.dynamodb_host import DynamoDBHost

if TYPE_CHECKING:
    from pydantic import BaseModel

    from cnes_domain.control_plane import RunDependency
    from cnes_domain.kernel import TenantId
    from cnes_infra.control_plane import Item

_READ_ATTEMPTS = 3


@dataclass(frozen=True, slots=True)
class RawHead:
    """Último manifesto raw aceito de uma fonte; created_at é o instante do manifesto."""

    source_type: str
    file_subtype: str
    agent_id: str
    created_at: datetime
    manifest_id: str
    manifest_key: str


def _raw_head(dependency: RunDependency, item: Item) -> RawHead:
    head = json.loads(payload(item))
    created_at, agent_id, _ = head["ordering"].split("#")
    manifest = head["chain"][-1]
    return RawHead(
        dependency.source_type,
        dependency.file_subtype,
        bytes.fromhex(agent_id).decode(),
        datetime.fromisoformat(created_at),
        manifest["manifest_id"],
        manifest["manifest_key"],
    )


class DynamoDBListings(DynamoDBHost):
    """Lista itens de um tenant com leitura forte e paginação completa."""

    def _list[T: BaseModel](
        self, tenant_id: TenantId, prefix: str, model_type: type[T]
    ) -> tuple[T, ...]:
        partition = tenant_partition(tenant_id)
        items = query_partition(self._client, self._table_name, partition, prefix)
        return tuple(decode_model(item, model_type) for item in items)

    def list_runs(self, tenant_id: TenantId) -> tuple[Run, ...]:
        """Returns: Todos os runs do tenant, sem ordem temporal."""
        return self._list(tenant_id, "RUN#", Run)

    def list_dataset_versions(
        self, tenant_id: TenantId, dataset_name: str | None = None
    ) -> tuple[DatasetVersion, ...]:
        """Returns: Versões publicadas do dataset, ou de todos quando omitido."""
        suffix = "" if dataset_name is None else f"{key_component(dataset_name)}#"
        return self._list(tenant_id, f"VERSION#{suffix}", DatasetVersion)

    def list_agents(self, tenant_id: TenantId) -> tuple[Agent, ...]:
        """Returns: Agentes registrados no tenant, inclusive revogados."""
        return self._list(tenant_id, "AGENT#", Agent)

    def list_raw_heads(
        self, tenant_id: TenantId, competencia: str, sources: tuple[RunDependency, ...]
    ) -> tuple[RawHead, ...]:
        """Returns: Cabeça RAW das fontes com manifesto aceito, lidas em uma transação."""
        if not sources:
            return ()
        keys = [
            item_key(
                raw_partition(tenant_id, source.source_type, source.file_subtype, competencia),
                "HEAD#CURRENT",
            )
            for source in sources
        ]
        responses = self._read_together(keys)
        return tuple(
            _raw_head(source, response["Item"])
            for source, response in zip(sources, responses, strict=True)
            if "Item" in response
        )

    def _read_together(self, keys: list[Item]) -> list[dict[str, Any]]:
        request = [{"Get": {"TableName": self._table_name, "Key": key}} for key in keys]
        attempt = 1
        while True:
            try:
                return self._client.transact_get_items(TransactItems=request)["Responses"]
            except ClientError as error:
                if attempt == _READ_ATTEMPTS or not transaction_conflict(error):
                    raise
            attempt += 1
