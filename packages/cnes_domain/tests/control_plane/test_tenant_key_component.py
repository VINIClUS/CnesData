"""tenant_id dos modelos do control plane segue o critério de parse_tenant_id."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from cnes_domain.control_plane import access_requests, commands, entities
from cnes_domain.control_plane.commands import BeginIdempotency
from cnes_domain.control_plane.entities import ControlPlaneModel, OutboxEvent
from cnes_domain.kernel.types import parse_tenant_id

if TYPE_CHECKING:
    from collections.abc import Callable

NOW = datetime(2026, 7, 15, 12, tzinfo=UTC)
_REAIS = ("354130", "prod-canary-" + "0123456789abcdef" * 2, "_billing")
_INVALIDOS = ("a/b", "a#RUN#b", "a\\b", ".", "..")


def _begin(tenant: str) -> BeginIdempotency:
    return BeginIdempotency.model_validate(
        {
            "tenant_id": tenant,
            "scope": "job",
            "key": "request-1",
            "request_hash": "a" * 64,
            "resource_id": "job-1",
            "now": NOW,
            "expires_at": NOW + timedelta(days=1),
        }
    )


def _outbox(tenant: str) -> OutboxEvent:
    return OutboxEvent.model_validate(
        {
            "tenant_id": tenant,
            "event_id": "event-1",
            "event_type": "run.published",
            "aggregate_id": "run-1",
            "payload": {},
            "created_at": NOW,
            "delivered_at": None,
        }
    )


def _modelos_com_tenant() -> list[type[ControlPlaneModel]]:
    pending: list[type[ControlPlaneModel]] = [ControlPlaneModel]
    found: list[type[ControlPlaneModel]] = []
    while pending:
        model = pending.pop()
        pending.extend(model.__subclasses__())
        if "tenant_id" in model.model_fields:
            found.append(model)
    return sorted(found, key=lambda model: model.__name__)


def _tenant_errors(model: type[ControlPlaneModel], tenant: str) -> list[str]:
    with pytest.raises(ValidationError) as info:
        model.model_validate({"tenant_id": tenant})
    return [str(item["msg"]) for item in info.value.errors() if item["loc"] == ("tenant_id",)]


_MODELOS = _modelos_com_tenant()
_BUILDERS = (_begin, _outbox)


@pytest.mark.parametrize("build", _BUILDERS)
@pytest.mark.parametrize("tenant", _INVALIDOS)
def test_begin_idempotency_e_outbox_rejeitam_tenant_com_separador_de_chave(
    build: Callable[[str], BeginIdempotency | OutboxEvent], tenant: str
) -> None:
    with pytest.raises(ValidationError, match="invalid_key_component"):
        build(tenant)


@pytest.mark.parametrize("build", _BUILDERS)
@pytest.mark.parametrize("tenant", _REAIS)
def test_begin_idempotency_e_outbox_aceitam_tenants_reais(
    build: Callable[[str], BeginIdempotency | OutboxEvent], tenant: str
) -> None:
    assert build(tenant).tenant_id == tenant


def test_descoberta_cobre_os_modelos_de_todos_os_modulos() -> None:
    names = {model.__name__ for model in _MODELOS}
    assert {model.__module__ for model in _MODELOS} == {
        access_requests.__name__,
        commands.__name__,
        entities.__name__,
    }
    assert {"BeginIdempotency", "OutboxEvent", "Tenant", "ClaimJob", "RunUnit"} <= names


@pytest.mark.parametrize("model", _MODELOS, ids=lambda model: model.__name__)
def test_tenant_id_de_todo_modelo_segue_o_criterio_de_parse_tenant_id(
    model: type[ControlPlaneModel],
) -> None:
    for tenant in _REAIS:
        assert parse_tenant_id(tenant) == tenant
        assert _tenant_errors(model, tenant) == []
    for tenant in _INVALIDOS:
        with pytest.raises(ValueError, match="invalid_key_component"):
            parse_tenant_id(tenant)
        assert _tenant_errors(model, tenant) == ["Value error, invalid_key_component"]
