"""Pedidos de acesso do HTTP ao DynamoDB em moto, no app de produção."""

from __future__ import annotations

import json
from dataclasses import dataclass
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import httpx
import pytest

from apps.central_api.tests import iam_route_trace
from apps.central_api.tests.iam_route_trace import SUBJECT, TENANT, TOKEN, recorded_api
from central_api import deps
from cnes_infra import config
from cnes_infra.auth import OidcPrincipal
from cnes_infra.control_plane import item_key, membership_key
from packages.cnes_infra.tests.aws.production_values import PRODUCTION_VALUES

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from fastapi.testclient import TestClient

ISSUER = PRODUCTION_VALUES["OIDC_ISSUER"]
MINE = "/api/v1/access-requests"
REVIEW = "/api/v1/dashboard/access-requests"
REASON = "Trabalho na Vigilância em Saúde"

PEOPLE = {
    TOKEN: OidcPrincipal(ISSUER, SUBJECT, None, None),
    "ana": OidcPrincipal(ISSUER, "sub-ana", None, None),
    "bia": OidcPrincipal(ISSUER, "sub-bia", "nao-verificado@example.org", "Claim do token"),
}
USERINFO = f"{PRODUCTION_VALUES['OIDC_DOMAIN']}/oauth2/userInfo"
CLAIMS = {
    TOKEN: {"sub": SUBJECT, "name": "Gestora Sintética"},
    "ana": {
        "sub": "sub-ana",
        "name": "Ana Sintética",
        "email": "ana@example.org",
        "email_verified": "true",
    },
}


class FakeIssuer:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.during: Callable[[], object] = lambda: None

    def client(self, **options: Any) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self._respond), **options)

    def _respond(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.during()
        claims = CLAIMS.get(request.headers["Authorization"].removeprefix("Bearer "))
        body = iter([json.dumps(claims).encode()])
        headers = {"Set-Cookie": "sessao=sintetica; Path=/"}
        return httpx.Response(401 if claims is None else 200, content=body, headers=headers)


@dataclass
class Api:
    client: TestClient

    def get(self, token: str, path: str, tenant: str | None = None, **params: Any) -> Any:
        return self.client.get(path, headers=self._headers(token, tenant), params=params)

    def post(self, token: str, path: str, body: Any, tenant: str | None = None) -> Any:
        return self.client.post(path, headers=self._headers(token, tenant), json=body)

    def ask(self, token: str, ibge: str = TENANT, reason: str = REASON) -> Any:
        return self.post(token, MINE, {"ibge": ibge, "reason": reason})

    def decide(self, token: str, request_id: str, decision: str) -> Any:
        return self.post(token, f"{REVIEW}/{request_id}/decision", {"decision": decision}, TENANT)

    def pending(self) -> list[dict[str, Any]]:
        items = self.get(TOKEN, REVIEW, TENANT).json()["items"]
        return [item for item in items if item["reason"] == REASON]

    def manager_item(self) -> tuple[Any, dict[str, Any]]:
        app: Any = self.client.app
        store = app.state.runtime.services.access_requests
        key = {"TableName": store._table, "Key": item_key(*membership_key(TENANT, SUBJECT))}
        return store._client, key

    @staticmethod
    def _headers(token: str, tenant: str | None) -> dict[str, str]:
        headers = {"Authorization": f"Bearer {token}"}
        return headers if tenant is None else headers | {"X-Tenant-Id": tenant}


@pytest.fixture
def issuer(monkeypatch: pytest.MonkeyPatch) -> FakeIssuer:
    fake = FakeIssuer()
    monkeypatch.setattr(deps, "httpx", SimpleNamespace(Client=fake.client))
    monkeypatch.setattr(iam_route_trace._Verifier, "userinfo_endpoint", USERINFO)
    return fake


@pytest.fixture
def api(
    session_root_ca: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, issuer: FakeIssuer
) -> Iterator[Api]:
    monkeypatch.setattr(iam_route_trace._Verifier, "verify", lambda _, token: PEOPLE[token])
    monkeypatch.setattr(config, "ACCESS_REQUESTS_RATE_LIMIT", "100/minute")
    monkeypatch.setattr(config, "ACCESS_DECISIONS_RATE_LIMIT", "100/minute")
    with recorded_api(session_root_ca) as (client, recorder):
        recorder.route = "seed"
        yield Api(client)


def test_pedido_aprovado_libera_o_municipio_como_viewer(api: Api) -> None:
    created = api.ask("ana", "3541307")
    assert created.status_code == 201
    assert created.json() | {"status": "pending", "ibge": TENANT} == created.json()
    assert api.get("ana", "/api/v1/dashboard/memberships").json() == []

    (pending,) = api.pending()
    assert pending["requester_email"] == "ana@example.org"
    assert pending["requester_name"] == "Ana Sintética"
    assert pending["request_id"] == created.json()["request_id"]
    decided = api.decide(TOKEN, pending["request_id"], "approve")

    assert decided.status_code == 200
    assert decided.json()["decided_by_name"] == "Gestora Sintética"
    memberships = api.get("ana", "/api/v1/dashboard/memberships").json()
    assert memberships == [{"tenant_id": TENANT, "municipality_name": "Epitácio", "role": "viewer"}]
    (mine,) = api.get("ana", f"{MINE}/mine").json()
    assert mine["status"] == "approved"
    assert mine["decided_at"] is not None
    assert api.ask("ana").json() == {"detail": "already_member"}


def test_rejeitado_nao_ganha_acesso_e_pode_pedir_de_novo(api: Api) -> None:
    request_id = api.ask("ana").json()["request_id"]
    assert api.decide(TOKEN, request_id, "reject").json()["status"] == "rejected"

    assert api.get("ana", "/api/v1/dashboard/memberships").json() == []
    assert api.get("ana", f"{MINE}/mine").json()[0]["status"] == "rejected"
    again = api.ask("ana")
    assert again.status_code == 201
    assert again.json()["request_id"] != request_id

    (pending,) = api.pending()
    assert pending["previous_status"] == "rejected"
    assert pending["previous_decided_at"] is not None
    page = api.get(TOKEN, REVIEW, TENANT, status="decided").json()
    assert [(item["request_id"], item["status"]) for item in page["items"]] == [
        (request_id, "rejected")
    ]
    assert page["items"][0]["decided_by_name"] == "Gestora Sintética"


def test_pedido_duplicado_e_decisao_dupla_respondem_409(api: Api) -> None:
    request_id = api.ask("ana").json()["request_id"]
    duplicated = api.ask("ana", "3541307")
    assert (duplicated.status_code, duplicated.json()) == (
        409,
        {"detail": "access_request_pending"},
    )

    assert api.decide(TOKEN, request_id, "approve").status_code == 200
    repeated = api.decide(TOKEN, request_id, "reject")
    assert (repeated.status_code, repeated.json()) == (409, {"detail": "access_request_decided"})


def test_viewer_nao_lista_nem_decide(api: Api) -> None:
    api.decide(TOKEN, api.ask("ana").json()["request_id"], "approve")
    request_id = api.ask("bia").json()["request_id"]

    for response in (api.get("ana", REVIEW, TENANT), api.decide("ana", request_id, "approve")):
        assert (response.status_code, response.json()) == (403, {"detail": "manager_required"})
    assert api.pending()[0]["requester_email"] is None


def test_quem_nao_e_membro_nao_ve_nem_decide(api: Api) -> None:
    request_id = api.ask("ana").json()["request_id"]
    for response in (api.get("ana", REVIEW, TENANT), api.decide("ana", request_id, "approve")):
        assert (response.status_code, response.json()) == (403, {"detail": "tenant_not_allowed"})


def test_municipio_sem_cadastro_responde_igual_e_gestor_de_outro_nao_decide(api: Api) -> None:
    known, unknown = api.ask("ana").json(), api.ask("ana", "355030").json()

    assert known.keys() == unknown.keys()
    assert (unknown["ibge"], unknown["status"]) == ("355030", "pending")
    assert [item["request_id"] for item in api.pending()] == [known["request_id"]]
    foreign = api.decide(TOKEN, unknown["request_id"], "approve")
    assert (foreign.status_code, foreign.json()) == (404, {"detail": "access_request_unknown"})


def test_respostas_nao_expoem_subject_e_nao_ficam_em_cache(api: Api) -> None:
    request_id = api.ask("ana").json()["request_id"]
    decided = api.decide(TOKEN, request_id, "approve")
    responses = [
        decided,
        api.get("ana", f"{MINE}/mine"),
        api.get(TOKEN, REVIEW, TENANT, status="decided"),
    ]

    for response in responses:
        assert "sub-ana" not in response.text
        assert SUBJECT not in response.text
        assert response.headers["Cache-Control"] == "private, no-store"


def test_listagem_pagina_pendentes_do_mais_antigo_e_decididos_do_mais_novo(api: Api) -> None:
    first, second = (api.ask(who).json()["request_id"] for who in ("ana", "bia"))

    page = api.get(TOKEN, REVIEW, TENANT, limit=2).json()
    assert page["items"][0]["reason"] == iam_route_trace.SEEDED_REASON
    assert (page["items"][1]["request_id"], page["total"]) == (first, 3)
    rest = api.get(TOKEN, REVIEW, TENANT, limit=2, cursor=page["next_cursor"]).json()
    assert [item["request_id"] for item in rest["items"]] == [second]
    assert (rest["next_cursor"], rest["total"]) == (None, 3)

    for request_id in (first, second):
        api.decide(TOKEN, request_id, "reject")
    page = api.get(TOKEN, REVIEW, TENANT, status="decided", limit=1).json()
    assert [item["request_id"] for item in page["items"]] == [second]
    rest = api.get(
        TOKEN, REVIEW, TENANT, status="decided", limit=1, cursor=page["next_cursor"]
    ).json()
    assert [item["request_id"] for item in rest["items"]] == [first]
    assert rest["total"] == 2
    assert rest["items"][0]["previous_status"] is None


def test_decididos_seguem_a_data_da_decisao_e_nao_a_do_pedido(api: Api) -> None:
    older, newer = (api.ask(who).json()["request_id"] for who in ("ana", "bia"))
    for request_id in (newer, older):
        assert api.decide(TOKEN, request_id, "reject").status_code == 200

    page = api.get(TOKEN, REVIEW, TENANT, status="decided").json()
    assert [item["request_id"] for item in page["items"]] == [older, newer]


@pytest.mark.parametrize("requester", ["ana", TOKEN])
def test_gestor_revogado_durante_a_consulta_ao_emissor_nao_decide(
    api: Api, issuer: FakeIssuer, requester: str
) -> None:
    client, key = api.manager_item()
    membership = client.get_item(**key)["Item"]
    client.delete_item(**key)
    request_id = api.ask(requester).json()["request_id"]
    client.put_item(TableName=key["TableName"], Item=membership)
    issuer.during = lambda: client.delete_item(**key)

    refused = api.decide(TOKEN, request_id, "approve")

    assert (refused.status_code, refused.json()) == (403, {"detail": "manager_required"})
    assert api.get(requester, "/api/v1/dashboard/memberships").json() == []
    assert api.get(requester, f"{MINE}/mine").json()[0]["status"] == "pending"


def test_pedido_inexistente_ou_decidido_nao_consulta_o_emissor(
    api: Api, issuer: FakeIssuer
) -> None:
    decided = api.ask("ana").json()["request_id"]
    api.decide(TOKEN, decided, "reject")
    issuer.requests.clear()

    assert api.decide(TOKEN, "a" * 32, "approve").status_code == 404
    assert api.decide(TOKEN, decided, "approve").status_code == 409
    assert issuer.requests == []


def test_decisao_tem_limite_proprio_por_ip(api: Api, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "ACCESS_DECISIONS_RATE_LIMIT", "1/minute")
    request_id = api.ask("ana").json()["request_id"]
    assert api.decide(TOKEN, "a" * 32, "approve").status_code == 404

    limited = api.decide(TOKEN, request_id, "approve")
    assert (limited.status_code, limited.headers["Retry-After"]) == (429, "60")
    assert api.ask("bia").status_code == 201


def test_meus_pedidos_vem_do_mais_novo_para_o_mais_antigo(api: Api) -> None:
    for ibge in ("355030", "350010", TENANT):
        assert api.ask("ana", ibge).status_code == 201
    mine = api.get("ana", f"{MINE}/mine").json()
    assert [item["ibge"] for item in mine] == [TENANT, "350010", "355030"]


def test_limite_de_pendentes_responde_409_mesmo_sem_cadastro(api: Api) -> None:
    for number in range(5):
        assert api.ask("ana", f"35000{number}").status_code == 201
    refused = api.ask("ana")
    assert (refused.status_code, refused.json()) == (409, {"detail": "access_request_limit"})


@pytest.mark.parametrize(
    "body",
    [
        {"ibge": "35413", "reason": REASON},
        {"ibge": "35413070", "reason": REASON},
        {"ibge": "٣٥٤١٣٠", "reason": REASON},
        {"ibge": TENANT, "reason": "  "},
        {"ibge": TENANT, "reason": "m" * 501},
        {"ibge": TENANT, "reason": "\x1c"},
        {"ibge": TENANT, "reason": "a\x1fb"},
        {"ibge": TENANT, "reason": "a\u202eb"},
        {"ibge": TENANT, "reason": "\u200b"},
        {"ibge": TENANT},
    ],
)
def test_rejeita_ibge_ou_motivo_invalido(api: Api, body: dict[str, str]) -> None:
    assert api.post("ana", MINE, body).status_code == 422


def test_email_do_corpo_e_ignorado(api: Api) -> None:
    api.post("bia", MINE, {"ibge": TENANT, "reason": REASON, "email": "falso@example.org"})
    assert api.pending()[0]["requester_email"] is None


def test_falha_do_emissor_grava_identidade_nula_e_ignora_claims_do_token(api: Api) -> None:
    assert api.ask("bia").status_code == 201
    (pending,) = api.pending()
    assert (pending["requester_email"], pending["requester_name"]) == (None, None)


def test_falha_do_emissor_nao_impede_a_decisao(api: Api, monkeypatch: pytest.MonkeyPatch) -> None:
    request_id = api.ask("ana").json()["request_id"]
    monkeypatch.delitem(CLAIMS, TOKEN)

    decided = api.decide(TOKEN, request_id, "approve")

    assert (decided.status_code, decided.json()["decided_by_name"]) == (200, None)


def test_consulta_o_emissor_uma_vez_por_criacao_e_decisao(api: Api, issuer: FakeIssuer) -> None:
    request_id = api.ask("ana").json()["request_id"]
    api.pending()
    api.get("ana", f"{MINE}/mine")
    api.decide(TOKEN, request_id, "approve")

    assert [str(request.url) for request in issuer.requests] == [USERINFO] * 2
    tokens = [request.headers["Authorization"] for request in issuer.requests]
    assert tokens == ["Bearer ana", f"Bearer {TOKEN}"]
    assert not any("Cookie" in request.headers for request in issuer.requests)


def test_exige_login(api: Api) -> None:
    body = {"ibge": TENANT, "reason": REASON}
    assert api.client.post(MINE, json=body).status_code == 401
    assert api.client.get(f"{MINE}/mine").status_code == 401
    assert api.client.get(REVIEW).status_code == 401


def test_criacao_tem_limite_por_ip(api: Api, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "ACCESS_REQUESTS_RATE_LIMIT", "1/minute")
    assert api.ask("ana").status_code == 201
    limited = api.ask("bia")
    assert (limited.status_code, limited.headers["Retry-After"]) == (429, "60")


def test_log_nao_leva_motivo_nem_email(api: Api, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("INFO"):
        request_id = api.ask("ana").json()["request_id"]
        api.decide(TOKEN, request_id, "approve")

    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name.startswith(("central_api", "cnes_infra"))
    ]
    requests = [message for message in messages if message.startswith("access_request_")]
    assert [message.split()[0] for message in requests] == [
        "access_request_created",
        "access_request_decided",
    ]
    private = (REASON, "ana@", "Sintética", TOKEN)
    assert not any(text in message for message in messages for text in private)


def test_armazenamento_indisponivel_responde_503(api: Api, monkeypatch: pytest.MonkeyPatch) -> None:
    app: Any = api.client.app
    monkeypatch.setattr(app.state.runtime.services.access_requests, "_table", "tabela-ausente")

    responses = [
        api.ask("ana"),
        api.get("ana", f"{MINE}/mine"),
        api.get(TOKEN, REVIEW, TENANT),
        api.decide(TOKEN, "a" * 32, "reject"),
    ]

    for response in responses:
        assert (response.status_code, response.json()) == (
            503,
            {"detail": "access_requests_unavailable"},
        )
