"""Testes da composição do gate de entitlement e dos callbacks de execução."""

import logging
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any, cast
from unittest.mock import Mock
from uuid import UUID

import pytest
from botocore.exceptions import ClientError

from cnes_domain.billing.core.errors import EntitlementDenied
from cnes_domain.billing.core.execution_policy import (
    BillingConcurrencyPolicy,
    BillingExecutionStarted,
)
from cnes_domain.billing.core.models import (
    BillingEnforcementMode,
    EntitlementAction,
    SubscriptionStatus,
)
from cnes_domain.billing.core.shadow import ShadowObservation
from cnes_domain.control_plane.entities import Run, RunDependency, RunDispatch
from cnes_domain.control_plane.enums import DispatchState, RunState
from cnes_domain.kernel.types import TenantId
from cnes_domain.runtime.profiles import BillingMode
from cnes_infra.billing.settings.settings import (
    LOCAL_BILLING_SETTINGS,
    BillingConfigurationError,
    BillingSettings,
)
from cnes_infra.billing.wiring.cache import LocalEntitlementCache
from cnes_infra.billing.wiring.enforcement import (
    RESERVATION_TTL,
    BillingGateResources,
    ChainedExecutionStarted,
    ShadowEntitlementGate,
    build_entitlement_gate,
    build_execution_callbacks,
)
from packages.cnes_infra.tests.billing.billing_factories import NOW, TABLE_NAME, make_snapshot
from packages.cnes_infra.tests.billing.quota_support import (
    ACCOUNT,
    make_quota_snapshot,
    make_run_request,
    quota_env,
    seed_snapshot,
)
from packages.cnes_infra.tests.billing.shadow_support import shadow_events, shadow_reasons

OFF = BillingEnforcementMode.OFF
SHADOW = BillingEnforcementMode.SHADOW
ENFORCE = BillingEnforcementMode.ENFORCE
SHADOW_LOGGER = "cnes_domain.billing.core.shadow"


def _clock() -> datetime:
    return NOW


def _settings(mode: BillingMode, enforcement: BillingEnforcementMode, ttl: int = 60):
    return BillingSettings(mode, enforcement, ttl)


def _resources(client=None, table=None) -> BillingGateResources:
    return BillingGateResources(_clock, 8, client, table)


class SpyObserver:
    def __init__(self) -> None:
        self.observations: list[ShadowObservation] = []

    def observe(self, observation: ShadowObservation) -> None:
        self.observations.append(observation)


def _shadow_gate(observer: SpyObserver) -> ShadowEntitlementGate:
    gate = build_entitlement_gate(
        _settings(BillingMode.STRIPE, SHADOW),
        _resources(Mock(), "tabela"),
    )
    assert isinstance(gate, ShadowEntitlementGate)
    cast("Any", gate)._observer = observer
    return gate


@pytest.mark.parametrize("enforcement", [OFF, SHADOW, ENFORCE])
def test_modo_disabled_monta_gate_sem_medicao_e_sem_dynamodb(enforcement):
    client = Mock()
    gate = build_entitlement_gate(_settings(BillingMode.DISABLED, enforcement), _resources(client))

    authorization = gate.authorize_create_run(make_run_request())

    assert authorization.plan_version_id == "local-unmetered-v1"
    assert authorization.budget_reservation_id is None
    assert authorization.max_concurrency == 8
    assert client.mock_calls == []
    assert type(gate).__name__ == "EntitlementGate"


def test_stripe_com_enforcement_off_monta_gate_sem_medicao():
    client = Mock()
    settings = _settings(BillingMode.STRIPE, OFF)

    gate = build_entitlement_gate(settings, _resources(client, TABLE_NAME))
    authorization = gate.authorize_create_run(make_run_request())

    assert authorization.budget_reservation_id is None
    assert authorization.plan_version_id == "local-unmetered-v1"
    assert client.mock_calls == []


def test_local_settings_montam_gate_sem_cliente():
    gate = build_entitlement_gate(LOCAL_BILLING_SETTINGS, _resources())

    assert gate.authorize_create_run(make_run_request()).budget_reservation_id is None


def test_fabrica_de_reserva_gera_uuid_e_ttl_de_quinze_minutos():
    gate = build_entitlement_gate(LOCAL_BILLING_SETTINGS, _resources())
    run_settings = gate._settings

    first = run_settings.reservation_id_factory()
    second = run_settings.reservation_id_factory()

    assert UUID(first).version == 4
    assert first != second
    assert run_settings.reservation_ttl == RESERVATION_TTL == timedelta(minutes=15)
    assert run_settings.deployment_max_concurrency == 8


@pytest.mark.parametrize("enforcement", [SHADOW, ENFORCE])
@pytest.mark.parametrize(
    "resources",
    [_resources(), _resources(Mock()), _resources(None, TABLE_NAME)],
)
def test_stripe_sem_cliente_ou_tabela_exige_dynamodb(enforcement, resources):
    with pytest.raises(BillingConfigurationError) as error:
        build_entitlement_gate(_settings(BillingMode.STRIPE, enforcement), resources)

    assert error.value.code == "billing_dynamodb_required"


def test_enforce_reserva_cota_sobre_dynamodb():
    with quota_env() as env:
        gate = build_entitlement_gate(
            _settings(BillingMode.STRIPE, ENFORCE),
            _resources(env.client, TABLE_NAME),
        )

        authorization = gate.authorize_create_run(make_run_request())

    assert authorization.budget_reservation_id is not None
    assert authorization.max_concurrency <= 8


def test_enforce_nega_quando_snapshot_ausente():
    with quota_env() as env:
        gate = build_entitlement_gate(
            _settings(BillingMode.STRIPE, ENFORCE),
            _resources(env.client, TABLE_NAME),
        )

        with pytest.raises(EntitlementDenied):
            gate.authorize_create_run(make_run_request(billing_account_id="ba_ausente"))


def test_enforce_usa_cache_local_quando_ttl_positivo():
    gate = build_entitlement_gate(
        _settings(BillingMode.STRIPE, ENFORCE, 30),
        _resources(Mock(), TABLE_NAME),
    )

    assert isinstance(gate._cache, LocalEntitlementCache)


def test_enforce_sem_cache_quando_ttl_zero():
    gate = build_entitlement_gate(
        _settings(BillingMode.STRIPE, ENFORCE, 0),
        _resources(Mock(), TABLE_NAME),
    )

    assert gate._cache is None


def test_shadow_delega_create_run_ao_observador_e_libera():
    observer = SpyObserver()
    gate = _shadow_gate(observer)
    request = make_run_request()

    authorization = gate.authorize_create_run(request)

    assert authorization.budget_reservation_id is None
    assert observer.observations == [
        ShadowObservation(EntitlementAction.CREATE_RUN, request.tenant_id, ACCOUNT),
    ]


def test_shadow_sem_snapshot_libera_e_registra_snapshot_missing(caplog):
    with quota_env() as env:
        gate = build_entitlement_gate(
            _settings(BillingMode.STRIPE, SHADOW),
            _resources(env.client, TABLE_NAME),
        )

        with caplog.at_level(logging.WARNING, logger=SHADOW_LOGGER):
            authorization = gate.authorize_create_run(
                make_run_request(billing_account_id="ba_ausente"),
            )
        reasons = shadow_reasons(env.client)

    assert authorization.budget_reservation_id is None
    assert reasons == ["snapshot_missing"]
    assert [r.getMessage() for r in caplog.records if r.name == SHADOW_LOGGER] == [
        "billing_shadow_denied action=create_run reason=snapshot_missing",
    ]


def test_shadow_com_snapshot_revogado_libera_e_registra_motivo():
    snapshot = replace(
        make_quota_snapshot(),
        subscription_status=SubscriptionStatus.ADMIN_REVOKED,
    )
    with quota_env(snapshot) as env:
        gate = build_entitlement_gate(
            _settings(BillingMode.STRIPE, SHADOW),
            _resources(env.client, TABLE_NAME),
        )

        authorization = gate.authorize_create_run(make_run_request())
        reasons = shadow_reasons(env.client)

    assert authorization.budget_reservation_id is None
    assert reasons == ["admin_revoked"]


def test_shadow_com_projecao_indisponivel_libera_sem_audit(caplog):
    client = Mock()
    client.get_item.side_effect = ClientError(
        {"Error": {"Code": "InternalServerError", "Message": "boom"}},
        "GetItem",
    )
    gate = build_entitlement_gate(
        _settings(BillingMode.STRIPE, SHADOW),
        _resources(client, TABLE_NAME),
    )

    with caplog.at_level(logging.WARNING, logger=SHADOW_LOGGER):
        authorization = gate.authorize_create_run(make_run_request())

    assert authorization.budget_reservation_id is None
    client.transact_write_items.assert_not_called()
    assert [r.getMessage() for r in caplog.records if r.name == SHADOW_LOGGER] == [
        "billing_shadow_observer_failed action=create_run code=dynamodb_unavailable",
    ]


def test_shadow_nao_grava_reserva_no_dynamodb():
    with quota_env() as env:
        gate = build_entitlement_gate(
            _settings(BillingMode.STRIPE, SHADOW),
            _resources(env.client, TABLE_NAME),
        )
        before = env.client.scan(TableName=TABLE_NAME)["Items"]

        authorization = gate.authorize_create_run(make_run_request())
        after = env.client.scan(TableName=TABLE_NAME)["Items"]

    assert authorization.budget_reservation_id is None
    assert after == before


def test_shadow_le_snapshot_real_do_dynamodb_sem_registrar_quando_permitido(caplog):
    with quota_env() as env:
        seed_snapshot(env.client, make_snapshot(ACCOUNT))
        gate = build_entitlement_gate(
            _settings(BillingMode.STRIPE, SHADOW),
            _resources(env.client, TABLE_NAME),
        )

        with caplog.at_level(logging.WARNING, logger=SHADOW_LOGGER):
            gate.authorize_create_run(make_run_request())
        events = shadow_events(env.client)

    assert isinstance(gate, ShadowEntitlementGate)
    assert events == []
    assert [r for r in caplog.records if r.name == SHADOW_LOGGER] == []


class FakeControlPlane:
    def get_active_run_dispatch(self, tenant_id, run_id):
        return None

    def get_run_dispatch(self, tenant_id, run_id):
        return None

    def get_run_billing_state(self, tenant_id, run_id):
        return None

    def bind_run_execution(self, command):
        raise AssertionError(command)


def _run() -> Run:
    return Run(
        tenant_id=TenantId("tenant-1"),
        run_id="run-1",
        competencia="2026-09",
        dataset_name="cnes",
        state=RunState.PROCESSING,
        dependencies=(RunDependency(source_type="cnes", file_subtype="pf", required=True),),
        missing_sources=(),
        created_at=NOW,
    )


def _dispatch() -> RunDispatch:
    return RunDispatch(
        tenant_id=TenantId("tenant-1"),
        run_id="run-1",
        wave_id="0123456789abcdef",
        dispatch_id="fedcba9876543210",
        generation=1,
        unit_ids=("u1",),
        state=DispatchState.RESERVED,
        lease_until=NOW,
    )


def test_callbacks_compoem_politica_e_started_encadeado():
    downstream = Mock()

    callbacks = build_execution_callbacks(
        _settings(BillingMode.STRIPE, ENFORCE),
        FakeControlPlane(),
        _resources(),
        downstream,
    )

    assert isinstance(callbacks.policy, BillingConcurrencyPolicy)
    assert isinstance(callbacks.started, ChainedExecutionStarted)
    assert isinstance(callbacks.started.billing, BillingExecutionStarted)
    assert callbacks.started.downstream is downstream


def test_callbacks_em_stripe_negam_run_sem_companion():
    callbacks = build_execution_callbacks(
        _settings(BillingMode.STRIPE, ENFORCE),
        FakeControlPlane(),
        _resources(),
        Mock(),
    )

    with pytest.raises(EntitlementDenied):
        callbacks.policy(_run(), _dispatch(), 4)


@pytest.mark.parametrize("enforcement", [OFF, SHADOW])
def test_callbacks_em_stripe_sem_enforce_aceitam_run_legado_sem_companion(enforcement):
    callbacks = build_execution_callbacks(
        _settings(BillingMode.STRIPE, enforcement),
        FakeControlPlane(),
        _resources(),
        Mock(),
    )

    permit = callbacks.policy(_run(), _dispatch(), 4)

    assert permit.max_concurrency == 4
    assert cast("Any", permit.binding_context).billing_account_id == "local-tenant-1"


def test_callbacks_em_disabled_devolvem_permit_sem_medicao():
    callbacks = build_execution_callbacks(
        LOCAL_BILLING_SETTINGS,
        FakeControlPlane(),
        _resources(),
        Mock(),
    )

    permit = callbacks.policy(_run(), _dispatch(), 4)

    assert permit.max_concurrency == 4
    assert cast("Any", permit.binding_context).billing_account_id == "local-tenant-1"


def test_started_encadeado_chama_billing_e_depois_downstream_com_mesmo_permit():
    order: list[str] = []
    billing = Mock(side_effect=lambda *args: order.append("billing"))
    downstream = Mock(side_effect=lambda *args: order.append("downstream"))
    permit: Any
    permit, request = object(), object()
    run = _run()

    ChainedExecutionStarted(billing, downstream)(run, request, "exec-1", permit)

    assert order == ["billing", "downstream"]
    assert billing.call_args.args == (run, request, "exec-1", permit)
    assert downstream.call_args.args[3] is permit
    assert downstream.call_args.args == billing.call_args.args


def test_started_encadeado_nao_chama_downstream_quando_billing_falha():
    billing = Mock(side_effect=RuntimeError("bind_failed"))
    downstream = Mock()

    permit: Any = object()

    with pytest.raises(RuntimeError, match="bind_failed"):
        ChainedExecutionStarted(billing, downstream)(_run(), object(), "exec-1", permit)

    downstream.assert_not_called()


def test_importar_billing_nao_carrega_sdk_remoto():
    code = (
        "import sys, cnes_infra.billing; "
        "print([m for m in ('stripe','boto3','botocore') if m in sys.modules])"
    )

    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
    )

    assert result.stdout.strip() == "[]"
