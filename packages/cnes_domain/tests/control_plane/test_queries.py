from dataclasses import FrozenInstanceError
from inspect import signature
from typing import Any, cast

import pytest

import cnes_domain
from cnes_domain import control_plane, ports
from cnes_domain.control_plane.entities import (
    Job,
    ManifestRef,
    RawManifestRecord,
    RawResyncState,
    Run,
)
from cnes_domain.control_plane.queries import (
    AgentRawManifestChainQuery,
    LatestSucceededJobQuery,
    RawIdentity,
    RawManifestByIdQuery,
    RawManifestChainQuery,
    RawResyncStateQuery,
    WaitingRunsForDependencyQuery,
)
from cnes_domain.ports.control_plane import ControlPlanePort, TypedRawQueryPort
from cnes_domain.types import TenantId


class _TypedQueries:
    def query_raw_manifest_by_id(self, query: RawManifestByIdQuery) -> RawManifestRecord | None:
        return None

    def query_agent_raw_manifest_chain(
        self, query: AgentRawManifestChainQuery
    ) -> tuple[ManifestRef, ...]:
        return ()

    def query_raw_resync_state(self, query: RawResyncStateQuery) -> RawResyncState | None:
        return None

    def query_latest_succeeded_job(self, query: LatestSucceededJobQuery) -> Job | None:
        return None

    def query_raw_manifest_chain(
        self, query: RawManifestChainQuery
    ) -> tuple[ManifestRef, ...]:
        return ()

    def query_waiting_runs_for_dependency(
        self, query: WaitingRunsForDependencyQuery
    ) -> tuple[Run, ...]:
        return ()


class _IncompleteQueries:
    def query_latest_succeeded_job(self, query: LatestSucceededJobQuery) -> Job | None:
        return None

    def query_raw_manifest_chain(
        self, query: RawManifestChainQuery
    ) -> tuple[ManifestRef, ...]:
        return ()

    def query_waiting_runs_for_dependency(
        self, query: WaitingRunsForDependencyQuery
    ) -> tuple[Run, ...]:
        return ()


def test_identidade_raw_aceita_componentes_canonicos() -> None:
    identity = RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")

    assert identity.tenant_id == "354130"
    assert identity.source_type == "CNES_LOCAL"
    assert identity.file_subtype == "CNES_VINCULO"
    assert identity.competencia == "2026-07"


@pytest.mark.parametrize(
    "values",
    [
        ("", "CNES_LOCAL", "CNES_VINCULO", "2026-07"),
        ("354130", "CNES#LOCAL", "CNES_VINCULO", "2026-07"),
        ("354130", "CNES_LOCAL", "..", "2026-07"),
        ("354130", "CNES_LOCAL", "CNES_VINCULO", "2026-7"),
    ],
)
def test_identidade_raw_rejeita_componentes_invalidos(
    values: tuple[TenantId, str, str, str],
) -> None:
    with pytest.raises(ValueError):
        RawIdentity(*values)


def test_identidade_raw_e_imutavel_e_sem_dicionario() -> None:
    identity = RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")

    with pytest.raises(FrozenInstanceError):
        cast("Any", identity).tenant_id = TenantId("outro")
    with pytest.raises(TypeError):
        vars(identity)


def test_consultas_raw_preservam_identidade_e_limites_padrao() -> None:
    identity = RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")

    latest = LatestSucceededJobQuery(identity, "agent-01")
    manifests = RawManifestChainQuery(identity)
    waiting = WaitingRunsForDependencyQuery(identity)
    by_id = RawManifestByIdQuery(TenantId("354130"), "manifest-1")
    agent_chain = AgentRawManifestChainQuery(identity, "agent-01")
    resync = RawResyncStateQuery(identity, "agent-01")

    assert latest.identity is identity
    assert latest.agent_id == "agent-01"
    assert manifests.limit == 31
    assert waiting.limit == 100
    assert (by_id.tenant_id, by_id.manifest_id) == ("354130", "manifest-1")
    assert agent_chain.limit == 31
    assert resync.identity is identity


def test_consulta_de_job_rejeita_agente_invalido() -> None:
    identity = RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")

    with pytest.raises(ValueError, match="invalid_key_component"):
        LatestSucceededJobQuery(identity, "agent#01")


def test_consultas_de_lista_aceitam_limite_nao_positivo() -> None:
    identity = RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")

    assert RawManifestChainQuery(identity, limit=0).limit == 0
    assert WaitingRunsForDependencyQuery(identity, limit=-1).limit == -1


@pytest.mark.parametrize(
    "query",
    [
        LatestSucceededJobQuery(
            RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07"),
            "agent-01",
        ),
        RawManifestChainQuery(
            RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")
        ),
        WaitingRunsForDependencyQuery(
            RawIdentity(TenantId("354130"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")
        ),
    ],
)
def test_consultas_raw_sao_imutaveis_e_sem_dicionario(query: Any) -> None:
    with pytest.raises(FrozenInstanceError):
        query.identity = RawIdentity(TenantId("outro"), "CNES_LOCAL", "CNES_VINCULO", "2026-07")
    with pytest.raises(TypeError):
        vars(query)


def test_porta_tipadas_reconhece_implementacao_em_runtime() -> None:
    assert isinstance(_TypedQueries(), TypedRawQueryPort)
    assert not isinstance(_IncompleteQueries(), TypedRawQueryPort)


def test_porta_tipadas_expoe_assinaturas_de_uma_consulta() -> None:
    assert str(signature(TypedRawQueryPort.query_raw_manifest_by_id)) == (
        "(self, query: 'RawManifestByIdQuery') -> 'RawManifestRecord | None'"
    )
    assert str(signature(TypedRawQueryPort.query_agent_raw_manifest_chain)) == (
        "(self, query: 'AgentRawManifestChainQuery') -> 'tuple[ManifestRef, ...]'"
    )
    assert str(signature(TypedRawQueryPort.query_raw_resync_state)) == (
        "(self, query: 'RawResyncStateQuery') -> 'RawResyncState | None'"
    )
    assert str(signature(TypedRawQueryPort.query_latest_succeeded_job)) == (
        "(self, query: 'LatestSucceededJobQuery') -> 'Job | None'"
    )
    assert str(signature(TypedRawQueryPort.query_raw_manifest_chain)) == (
        "(self, query: 'RawManifestChainQuery') -> 'tuple[ManifestRef, ...]'"
    )
    assert str(signature(TypedRawQueryPort.query_waiting_runs_for_dependency)) == (
        "(self, query: 'WaitingRunsForDependencyQuery') -> 'tuple[Run, ...]'"
    )


def test_porta_da_fase_um_preserva_assinaturas_raw() -> None:
    assert str(signature(ControlPlanePort.latest_succeeded_job)) == (
        "(self, tenant_id: 'TenantId', agent_id: 'str', source_type: 'str', "
        "file_subtype: 'str', competencia: 'str') -> 'Job | None'"
    )
    assert str(signature(ControlPlanePort.list_raw_manifest_chain)) == (
        "(self, tenant_id: 'TenantId', source_type: 'str', file_subtype: 'str', "
        "competencia: 'str', limit: 'int' = 31) -> 'tuple[ManifestRef, ...]'"
    )
    assert str(signature(ControlPlanePort.list_waiting_runs_for_dependency)) == (
        "(self, tenant_id: 'TenantId', source_type: 'str', file_subtype: 'str', "
        "competencia: 'str', limit: 'int' = 100) -> 'tuple[Run, ...]'"
    )


@pytest.mark.parametrize(
    "name",
    [
        "LatestSucceededJobQuery",
        "RawIdentity",
        "RawManifestChainQuery",
        "WaitingRunsForDependencyQuery",
    ],
)
def test_consultas_raw_sao_exportadas_pelo_dominio(name: str) -> None:
    expected = getattr(control_plane, name)

    assert getattr(cnes_domain, name) is expected


@pytest.mark.parametrize(
    "name",
    [
        "LatestSucceededJobQuery",
        "RawIdentity",
        "RawManifestChainQuery",
        "WaitingRunsForDependencyQuery",
    ],
)
def test_consultas_raw_sao_exportadas_pelas_portas(name: str) -> None:
    assert getattr(ports, name) is getattr(control_plane, name)


def test_porta_tipadas_e_exportada_pelo_dominio() -> None:
    assert cnes_domain.TypedRawQueryPort is TypedRawQueryPort
    assert ports.TypedRawQueryPort is TypedRawQueryPort
