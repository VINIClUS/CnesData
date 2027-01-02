"""Identidade pelo userinfo de um emissor falso."""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from typing import TYPE_CHECKING

import httpx
import pytest

from cnes_infra.auth.userinfo import OidcUserInfo, UserIdentity

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

ISSUER = "https://idp.example.test/pool"
DOMAIN = "https://login.example.test"
URL = f"{DOMAIN}/oauth2/userInfo"
TOKEN = "access-token-sintetico"  # noqa: S105
CLAIMS = {
    "sub": "sub-ana",
    "name": "Ana Sintética",
    "email": "ana@example.org",
    "email_verified": True,
}
EMPTY = UserIdentity()


def _response(body: bytes, status: int = 200) -> httpx.Response:
    headers = {"Location": "https://evil.test/userInfo"} if status == 302 else {}
    chunks = (body[start : start + 4096] for start in range(0, len(body), 4096))
    return httpx.Response(status, content=chunks, headers=headers)


def _json(claims: object) -> bytes:
    return json.dumps(claims).encode()


class Issuer:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.returns(_json(CLAIMS))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.respond(request)

    def returns(self, body: bytes, status: int = 200) -> None:
        self.respond: Callable[[httpx.Request], httpx.Response] = lambda _: _response(body, status)


@pytest.fixture
def issuer() -> Issuer:
    return Issuer()


def _lookup(issuer: Issuer, url: str | None = URL, timeout: float = 3.0) -> UserIdentity:
    with httpx.Client(transport=httpx.MockTransport(issuer)) as client:
        userinfo = OidcUserInfo(client, lambda: url, (ISSUER, DOMAIN), timeout)
        try:
            return userinfo.identity(TOKEN, "sub-ana")
        finally:
            userinfo.close()


def test_devolve_nome_e_email_verificado_em_uma_chamada(issuer: Issuer) -> None:
    assert _lookup(issuer) == UserIdentity("ana@example.org", "Ana Sintética")
    (request,) = issuer.requests
    assert str(request.url) == URL
    assert request.headers["Authorization"] == f"Bearer {TOKEN}"


def test_aceita_email_verified_em_texto_como_o_cognito_envia(issuer: Issuer) -> None:
    issuer.returns(_json(CLAIMS | {"email_verified": "true"}))
    assert _lookup(issuer).email == "ana@example.org"


@pytest.mark.parametrize("verified", [False, "false", None, "True", 1, 1.0, 2, [], {}])
def test_email_nao_verificado_e_descartado_sem_perder_o_nome(
    issuer: Issuer, verified: object
) -> None:
    issuer.returns(_json(CLAIMS | {"email_verified": verified}))
    assert _lookup(issuer) == UserIdentity(None, "Ana Sintética")


@pytest.mark.parametrize("value", [None, 7, " ", "a\nb", "x" * 255])
def test_texto_invalido_vira_nulo(issuer: Issuer, value: object) -> None:
    issuer.returns(_json(CLAIMS | {"email": value, "name": value}))
    assert _lookup(issuer) == EMPTY


@pytest.mark.parametrize(
    "case",
    [
        (200, _json(CLAIMS | {"sub": "sub-bia"}), "subject_mismatch"),
        (200, _json({"email": "ana@example.org", "email_verified": True}), "subject_mismatch"),
        (401, _json(CLAIMS), "status_401"),
        (302, b"", "status_302"),
        (200, b"x" * (64 * 1024 + 1), "too_large"),
        (200, b"<html>", "not_json"),
        (200, b"\xff\xfe\x00", "not_json"),
        (200, b"[" * 60_000, "not_json"),
        (200, _json([CLAIMS]), "not_object"),
    ],
)
def test_resposta_recusada_vira_identidade_vazia(
    issuer: Issuer, caplog: pytest.LogCaptureFixture, case: tuple[int, bytes, str]
) -> None:
    status, body, reason = case
    issuer.returns(body, status)

    assert _lookup(issuer) == EMPTY

    assert len(issuer.requests) == 1
    messages = [r.getMessage() for r in caplog.records if r.name == "cnes_infra.auth.userinfo"]
    assert messages == [f"oidc_userinfo_ignored reason={reason}"]


def test_falha_de_rede_vira_identidade_vazia(
    issuer: Issuer, caplog: pytest.LogCaptureFixture
) -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"recusado {TOKEN}", request=request)

    issuer.respond = refuse

    assert _lookup(issuer) == EMPTY
    assert len(issuer.requests) == 1
    assert "reason=ConnectError" in caplog.text
    assert TOKEN not in caplog.text


def test_emissor_lento_nao_passa_do_prazo_total(
    issuer: Issuer, caplog: pytest.LogCaptureFixture
) -> None:
    release = Event()

    def stall(_: httpx.Request) -> httpx.Response:
        release.wait(10)
        return httpx.Response(200, json=CLAIMS)

    issuer.respond = stall
    started = time.monotonic()
    try:
        assert _lookup(issuer, timeout=0.1) == EMPTY
        assert time.monotonic() - started < 5
    finally:
        release.set()
    assert "reason=timeout" in caplog.text


def test_resposta_gotejada_libera_a_thread_no_prazo(issuer: Issuer) -> None:
    sent: list[int] = []

    def drip() -> Iterator[bytes]:
        for index in range(100):
            sent.append(index)
            time.sleep(0.05)
            yield b" "

    issuer.respond = lambda _: httpx.Response(200, content=drip())
    with httpx.Client(transport=httpx.MockTransport(issuer)) as client:
        userinfo = OidcUserInfo(client, lambda: URL, (ISSUER, DOMAIN), 0.2)
        assert userinfo.identity(TOKEN, "sub-ana") == EMPTY
        userinfo._executor.shutdown(wait=True)

    assert len(sent) < 50


def test_consulta_depois_do_desligamento_vira_identidade_vazia(issuer: Issuer) -> None:
    with httpx.Client(transport=httpx.MockTransport(issuer)) as client:
        userinfo = OidcUserInfo(client, lambda: URL, (ISSUER, DOMAIN))
        userinfo.close()
        assert userinfo.identity(TOKEN, "sub-ana") == EMPTY
    assert issuer.requests == []


def test_cliente_ja_fechado_vira_identidade_vazia(issuer: Issuer) -> None:
    client = httpx.Client(transport=httpx.MockTransport(issuer))
    userinfo = OidcUserInfo(client, lambda: URL, (ISSUER, DOMAIN))
    client.close()
    assert userinfo.identity(TOKEN, "sub-ana") == EMPTY
    userinfo.close()


def test_desligamento_com_consulta_na_fila_vira_identidade_vazia(issuer: Issuer) -> None:
    release = Event()

    def stall(_: httpx.Request) -> httpx.Response:
        release.wait(10)
        return httpx.Response(401)

    issuer.respond = stall
    with httpx.Client(transport=httpx.MockTransport(issuer)) as client:
        userinfo = OidcUserInfo(client, lambda: URL, (ISSUER, DOMAIN), 10)
        with ThreadPoolExecutor(5) as callers:
            calls = [callers.submit(userinfo.identity, TOKEN, "sub-ana") for _ in range(5)]
            while userinfo._executor._work_queue.qsize() < 1 or len(issuer.requests) < 4:
                time.sleep(0.01)
            userinfo.close()
            release.set()
            assert [call.result(timeout=5) for call in calls] == [EMPTY] * 5
    assert len(issuer.requests) == 4


@pytest.mark.parametrize(
    "url",
    [
        None,
        "http://login.example.test/oauth2/userInfo",
        "https://evil.test/oauth2/userInfo",
        "https://login.example.test.evil.test/userInfo",
        "https://login.example.test@evil.test/userInfo",
        "https://login.example.test:8443/userInfo",
        "https://[login.example.test/userInfo",
    ],
)
def test_token_nao_sai_para_endpoint_ausente_ou_fora_do_emissor(
    issuer: Issuer, url: str | None
) -> None:
    assert _lookup(issuer, url) == EMPTY
    assert issuer.requests == []


def test_aceita_endpoint_no_host_do_proprio_emissor(issuer: Issuer) -> None:
    assert _lookup(issuer, "https://idp.example.test/userinfo").name == "Ana Sintética"


def test_identidade_nao_aparece_no_repr() -> None:
    assert repr(UserIdentity("ana@example.org", "Ana")) == "UserIdentity()"
