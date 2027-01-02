"""Pedidos de acesso sobre DynamoDB em moto, incluindo corridas de escrita."""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import boto3
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from moto import mock_aws

from cnes_domain.control_plane.access_requests import (
    AccessDecision,
    AccessRequest,
    AccessRequestError,
    AccessRequestErrorCode,
    AccessRequestStatus,
    AccessVerdict,
    NewAccessRequest,
)
from cnes_domain.control_plane.entities import Membership
from cnes_domain.kernel.types import TenantId
from cnes_infra.auth.dynamodb_memberships import DynamoDBMembershipCandidates
from cnes_infra.control_plane.dynamodb_keys import item_key, membership_key
from cnes_infra.control_plane_store.dynamodb_access_requests import DynamoDBAccessRequests
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import (
    _TABLE_NAME,
    _create_table,
)
from packages.cnes_infra.tests.control_plane.test_dynamodb_stale_gsi import OneItemPageClient

NOW = datetime(2027, 1, 2, 12, tzinfo=UTC)
TENANT, OTHER = TenantId("354130"), TenantId("355030")
USER, ISSUER = "user-1", "https://idp.example.test"
MANAGERS = ("gestor-1", "gestor-2")
MANY = tuple(TenantId(f"35000{number}") for number in range(6))
Code = AccessRequestErrorCode


class RacingClient:
    """Executa a escrita concorrente logo antes da transação observada."""

    def __init__(self, client: Any, race: Callable[[], object]) -> None:
        self._client, self._race = client, race

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    def transact_write_items(self, **request: Any) -> Any:
        self._race()
        return self._client.transact_write_items(**request)


class FailingClient:
    def __init__(self, client: Any, operation: str, error: Exception) -> None:
        self._client, self._operation, self._error = client, operation, error

    def __getattr__(self, name: str) -> Any:
        return self._fail if name == self._operation else getattr(self._client, name)

    def _fail(self, **_: Any) -> None:
        raise self._error


@pytest.fixture
def client() -> Iterator[Any]:
    with mock_aws():
        dynamodb = boto3.client("dynamodb", region_name="us-east-1")
        _create_table(dynamodb)
        control = _control(dynamodb)
        for tenant_id in (TENANT, OTHER, *MANY):
            for manager in MANAGERS:
                control.put_membership(_membership("gestor", manager, tenant_id))
        yield dynamodb


def _store(client: Any) -> DynamoDBAccessRequests:
    return DynamoDBAccessRequests(client, _TABLE_NAME, lambda: NOW, uuid4)


def _control(client: Any) -> DynamoDBControlPlane:
    return DynamoDBControlPlane(client, _TABLE_NAME, lambda: NOW)


def _new(tenant_id: TenantId = TENANT, user_id: str = USER) -> NewAccessRequest:
    return NewAccessRequest(
        tenant_id=tenant_id,
        user_id=user_id,
        oidc_issuer=ISSUER,
        email=None,
        name="Ana",
        reason="Vigilância",
    )


def _verdict(
    status: AccessRequestStatus = AccessRequestStatus.APPROVED, decided_by: str = MANAGERS[0]
) -> AccessVerdict:
    return AccessVerdict(status=status, decided_by=decided_by, decided_by_name="Gestora")


def _decision(status: AccessRequestStatus = AccessRequestStatus.APPROVED) -> AccessDecision:
    return AccessDecision(**_verdict(status).model_dump(), decided_at=NOW)


def _membership(role: str, user_id: str = USER, tenant_id: TenantId = TENANT) -> Membership:
    return Membership(
        tenant_id=tenant_id, user_id=user_id, role=role, created_at=NOW, oidc_issuer=ISSUER
    )


def _revoke(client: Any, user_id: str) -> None:
    client.delete_item(TableName=_TABLE_NAME, Key=item_key(*membership_key(TENANT, user_id)))


def _code(call: Callable[[], object]) -> AccessRequestErrorCode:
    with pytest.raises(AccessRequestError) as caught:
        call()
    return caught.value.code


def test_pedido_criado_aparece_para_o_usuario_e_para_o_municipio(client: Any) -> None:
    store = _store(client)
    created = store.create(_new())

    assert store.list_by_user(USER) == (created,)
    assert store.list_by_tenant(TENANT) == (created,)
    assert store.list_by_user("user-2") == store.list_by_tenant(OTHER) == ()


def test_listagem_percorre_todas_as_paginas(client: Any) -> None:
    store = _store(client)
    created = {store.create(_new(user_id=f"user-{n}")).request_id for n in range(3)}

    listed = _store(OneItemPageClient(client)).list_by_tenant(TENANT)

    assert {request.request_id for request in listed} == created


def test_leitor_de_memberships_ignora_pedido_de_acesso(client: Any) -> None:
    _store(client).create(_new())
    candidates = DynamoDBMembershipCandidates(client, _TABLE_NAME)
    assert candidates.list_candidates(USER) == ()

    _control(client).put_membership(_membership("viewer"))
    assert candidates.list_candidates(USER) == (TENANT,)


def test_recusa_pedido_duplicado_enquanto_pendente(client: Any) -> None:
    store = _store(client)
    store.create(_new())
    assert _code(lambda: store.create(_new())) is Code.PENDING


def test_recusa_pedido_de_quem_ja_e_membro(client: Any) -> None:
    _control(client).put_membership(_membership("viewer"))
    assert _code(lambda: _store(client).create(_new())) is Code.ALREADY_MEMBER


def test_rejeitado_pode_pedir_de_novo_com_outro_id(client: Any) -> None:
    store = _store(client)
    first = store.create(_new())
    store.decide(TENANT, first.request_id, _verdict(AccessRequestStatus.REJECTED))
    assert _control(client).get_membership(TENANT, USER) is None

    second = store.create(_new())

    assert store.list_by_tenant(TENANT) == (second,)
    assert second.status is AccessRequestStatus.PENDING
    stale = _code(lambda: store.decide(TENANT, first.request_id, _verdict()))
    assert stale is Code.DECIDED


def test_novo_pedido_preserva_o_historico_e_aponta_a_decisao_anterior(client: Any) -> None:
    store = _store(client)
    first = store.create(_new())
    rejected = store.decide(TENANT, first.request_id, _verdict(AccessRequestStatus.REJECTED))

    second = store.create(_new())
    assert second.previous_decision == _decision(AccessRequestStatus.REJECTED)
    assert store.list_decisions(TENANT) == (rejected,)

    approved = store.decide(TENANT, second.request_id, _verdict())
    history = {request.request_id: request for request in store.list_decisions(TENANT)}
    assert history == {first.request_id: rejected, second.request_id: approved}
    assert store.list_decisions(OTHER) == ()


def test_terceiro_pedido_aponta_a_decisao_mais_recente(client: Any) -> None:
    store = _store(client)
    for manager in MANAGERS:
        request_id = store.create(_new()).request_id
        store.decide(TENANT, request_id, _verdict(AccessRequestStatus.REJECTED, manager))

    previous = store.create(_new()).previous_decision

    assert previous is not None
    assert previous.decided_by == MANAGERS[1]


def test_decisao_recusada_nao_deixa_historico(client: Any) -> None:
    store = _store(client)
    request_id = store.create(_new()).request_id
    control = _control(client)
    racing = _store(RacingClient(client, lambda: control.put_membership(_membership("gestor"))))

    assert _code(lambda: racing.decide(TENANT, request_id, _verdict())) is Code.UNAVAILABLE
    assert store.list_decisions(TENANT) == ()


def test_escritas_usam_so_put_e_condition_check(client: Any) -> None:
    written: list[Any] = []

    class Spy(FailingClient):
        def transact_write_items(self, **request: Any) -> Any:
            written.extend(request["TransactItems"])
            return self._client.transact_write_items(**request)

    store = _store(Spy(client, "nenhuma", ValueError()))
    store.decide(TENANT, store.create(_new()).request_id, _verdict())

    assert {kind for action in written for kind in action} == {"Put", "ConditionCheck"}
    assert all("ConditionExpression" in body for action in written for body in action.values())


def test_conta_nao_passa_de_cinco_pedidos_pendentes(client: Any) -> None:
    store = _store(client)
    created = [store.create(_new(tenant_id)) for tenant_id in MANY[:5]]

    assert _code(lambda: store.create(_new(MANY[5]))) is Code.LIMIT
    assert _code(lambda: store.create(_new(MANY[0]))) is Code.PENDING
    assert store.create(_new(MANY[5], "user-2")).user_id == "user-2"

    store.decide(MANY[0], created[0].request_id, _verdict(AccessRequestStatus.REJECTED))
    assert store.create(_new(MANY[5])).status is AccessRequestStatus.PENDING


def test_membership_criada_durante_o_pedido_impede_o_registro(client: Any) -> None:
    control = _control(client)
    racing = _store(RacingClient(client, lambda: control.put_membership(_membership("viewer"))))

    assert _code(lambda: racing.create(_new())) is Code.ALREADY_MEMBER
    assert _store(client).list_by_tenant(TENANT) == ()


def test_aprovar_cria_membership_viewer_e_registra_quem_decidiu(client: Any) -> None:
    store = _store(client)
    created = store.create(_new())

    decided = store.decide(TENANT, created.request_id, _verdict())

    assert decided.decision == _decision()
    assert store.list_by_tenant(TENANT) == (decided,)
    assert _control(client).get_membership(TENANT, USER) == _membership("viewer")


def test_aprovar_preserva_membership_ja_existente(client: Any) -> None:
    store = _store(client)
    created = store.create(_new())
    _control(client).put_membership(_membership("gestor"))

    decided = store.decide(TENANT, created.request_id, _verdict())

    assert decided.status is AccessRequestStatus.APPROVED
    assert _control(client).get_membership(TENANT, USER) == _membership("gestor")


def test_pedido_de_outro_municipio_e_desconhecido(client: Any) -> None:
    store = _store(client)
    created = store.create(_new())
    assert _code(lambda: store.decide(OTHER, created.request_id, _verdict())) is Code.UNKNOWN
    assert store.list_by_tenant(TENANT) == (created,)


def test_rejeicao_concorrente_vence_e_aprovacao_nao_concede_acesso(client: Any) -> None:
    store = _store(client)
    request_id = store.create(_new()).request_id
    rejected = _verdict(AccessRequestStatus.REJECTED)
    racing = _store(RacingClient(client, lambda: store.decide(TENANT, request_id, rejected)))

    assert _code(lambda: racing.decide(TENANT, request_id, _verdict())) is Code.DECIDED
    assert store.list_by_tenant(TENANT)[0].decision == _decision(AccessRequestStatus.REJECTED)
    assert _control(client).get_membership(TENANT, USER) is None


def test_membership_criada_durante_a_aprovacao_nao_e_sobrescrita(client: Any) -> None:
    store = _store(client)
    request_id = store.create(_new()).request_id
    control = _control(client)
    racing = _store(RacingClient(client, lambda: control.put_membership(_membership("gestor"))))

    assert _code(lambda: racing.decide(TENANT, request_id, _verdict())) is Code.UNAVAILABLE
    assert control.get_membership(TENANT, USER) == _membership("gestor")
    assert store.decide(TENANT, request_id, _verdict()).status is AccessRequestStatus.APPROVED


def test_membership_revogada_durante_a_aprovacao_nao_deixa_aprovado_sem_acesso(
    client: Any,
) -> None:
    store, control = _store(client), _control(client)
    request_id = store.create(_new()).request_id
    control.put_membership(_membership("gestor"))
    racing = _store(RacingClient(client, lambda: _revoke(client, USER)))

    assert _code(lambda: racing.decide(TENANT, request_id, _verdict())) is Code.UNAVAILABLE
    store.decide(TENANT, request_id, _verdict())
    assert control.get_membership(TENANT, USER) == _membership("viewer")


@pytest.mark.parametrize("status", [AccessRequestStatus.APPROVED, AccessRequestStatus.REJECTED])
@pytest.mark.parametrize("requester", [USER, MANAGERS[0]])
@pytest.mark.parametrize("during_commit", [True, False])
def test_gestor_revogado_nao_decide_pedido_de_terceiro_nem_o_proprio(
    client: Any, status: AccessRequestStatus, requester: str, during_commit: bool
) -> None:
    store, control = _store(client), _control(client)
    _revoke(client, requester)
    pending = store.create(_new(user_id=requester))
    control.put_membership(_membership("gestor", MANAGERS[0]))
    if during_commit:
        store = _store(RacingClient(client, lambda: _revoke(client, MANAGERS[0])))
    else:
        _revoke(client, MANAGERS[0])

    refused = _code(lambda: store.decide(TENANT, pending.request_id, _verdict(status)))

    assert refused is Code.NOT_MANAGER
    assert control.get_membership(TENANT, requester) is None
    assert store.list_by_tenant(TENANT) == (pending,)
    assert store.list_decisions(TENANT) == ()


@pytest.mark.parametrize("during_commit", [True, False])
def test_gestor_rebaixado_a_viewer_nao_decide(client: Any, during_commit: bool) -> None:
    store = _store(client)
    pending = store.create(_new())

    def demote() -> None:
        _revoke(client, MANAGERS[0])
        _control(client).put_membership(_membership("viewer", MANAGERS[0]))

    if during_commit:
        store = _store(RacingClient(client, demote))
    else:
        demote()

    refused = _code(lambda: store.decide(TENANT, pending.request_id, _verdict()))
    assert refused is Code.NOT_MANAGER
    assert store.list_by_tenant(TENANT) == (pending,)


def test_gestor_ativo_aprova_o_proprio_pedido_e_continua_gestor(client: Any) -> None:
    store, control = _store(client), _control(client)
    _revoke(client, MANAGERS[0])
    request_id = store.create(_new(user_id=MANAGERS[0])).request_id
    control.put_membership(_membership("gestor", MANAGERS[0]))

    assert store.decide(TENANT, request_id, _verdict()).status is AccessRequestStatus.APPROVED
    assert control.get_membership(TENANT, MANAGERS[0]) == _membership("gestor", MANAGERS[0])


def test_require_pending_distingue_pendente_decidido_e_desconhecido(client: Any) -> None:
    store = _store(client)
    request_id = store.create(_new()).request_id
    store.require_pending(TENANT, request_id)
    assert _code(lambda: store.require_pending(OTHER, request_id)) is Code.UNKNOWN

    store.decide(TENANT, request_id, _verdict())
    assert _code(lambda: store.require_pending(TENANT, request_id)) is Code.DECIDED


def test_criacao_concorrente_mantem_um_so_pedido(client: Any) -> None:
    store = _store(client)
    winners: list[AccessRequest] = []
    racing = _store(RacingClient(client, lambda: winners.append(store.create(_new()))))

    assert _code(lambda: racing.create(_new())) is Code.PENDING
    assert store.list_by_tenant(TENANT) == tuple(winners)


def _client_error(code: str, *reasons: str) -> ClientError:
    response: Any = {
        "Error": {"Code": code, "Message": "x"},
        "CancellationReasons": [{"Code": reason} for reason in reasons],
    }
    return ClientError(response, "TransactWriteItems")


@pytest.mark.parametrize(
    "error",
    [
        _client_error("TransactionCanceledException", "TransactionConflict", "None"),
        _client_error("InternalServerError"),
        EndpointConnectionError(endpoint_url="https://dynamodb.test"),
    ],
)
def test_falha_de_escrita_vira_indisponibilidade(client: Any, error: Exception) -> None:
    failing = _store(FailingClient(client, "transact_write_items", error))
    assert _code(lambda: failing.create(_new())) is Code.UNAVAILABLE


@pytest.mark.parametrize("operation", ["query", "get_item"])
def test_falha_de_leitura_vira_indisponibilidade(client: Any, operation: str) -> None:
    failing = _store(FailingClient(client, operation, _client_error("InternalServerError")))
    calls = {
        "query": lambda: failing.list_by_user(USER),
        "get_item": lambda: failing.create(_new()),
    }
    assert _code(calls[operation]) is Code.UNAVAILABLE
