"""Contrato do pedido de acesso municipal."""

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from cnes_domain.control_plane.access_requests import (
    AccessDecision,
    AccessRequest,
    AccessRequestError,
    AccessRequestErrorCode,
    AccessRequestStatus,
)
from cnes_domain.kernel.types import TenantId

NOW = datetime(2027, 1, 2, 12, tzinfo=UTC)


def _request(**changes: object) -> AccessRequest:
    fields: dict[str, object] = {
        "request_id": "a" * 32,
        "tenant_id": TenantId("354130"),
        "user_id": "user-1",
        "oidc_issuer": "https://idp.example.test",
        "email": None,
        "name": None,
        "reason": "Vigilância",
        "created_at": NOW,
    }
    return AccessRequest.model_validate(fields | changes)


def _decision(**changes: object) -> AccessDecision:
    fields: dict[str, object] = {
        "status": AccessRequestStatus.REJECTED,
        "decided_by": "gestor-1",
        "decided_by_name": None,
        "decided_at": NOW,
    }
    return AccessDecision.model_validate(fields | changes)


def test_pedido_sem_decisao_esta_pendente() -> None:
    assert _request().status is AccessRequestStatus.PENDING


def test_situacao_do_pedido_vem_da_decisao() -> None:
    assert _request(decision=_decision()).status is AccessRequestStatus.REJECTED


def test_decisao_nao_pode_ser_pendente() -> None:
    with pytest.raises(ValidationError, match="decision_not_final"):
        _decision(status=AccessRequestStatus.PENDING)


@pytest.mark.parametrize(
    "changes",
    [
        {"reason": ""},
        {"reason": "   "},
        {"reason": "m" * 501},
        {"user_id": " "},
        {"email": " "},
        {"name": " "},
        {"request_id": "nao-hex"},
        {"created_at": NOW.astimezone(timezone(timedelta(hours=-3)))},
    ],
)
def test_rejeita_pedido_invalido(changes: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        _request(**changes)


@pytest.mark.parametrize(
    "reason",
    [
        "a\x1cb",
        "\x1f",
        "a\tb",
        "a\rb",
        "a\x00",
        "a\x85b",
        "a\u202eb",
        "a\u2066b",
        "a\u200fb",
        "\u200b",
        "\u3164",
        "\u2800 \n",
        "\U000e0041",
        "\u0301",
        "\U0001d173",
    ],
)
def test_rejeita_motivo_com_controle_bidi_ou_sem_caractere_visivel(reason: str) -> None:
    with pytest.raises(ValidationError):
        _request(reason=reason)


@pytest.mark.parametrize("reason", ["linha 1\nlinha 2", "é", "😀", "m" * 500])
def test_aceita_motivo_visivel_com_quebra_de_linha(reason: str) -> None:
    assert _request(reason=reason).reason == reason


def test_motivo_nome_e_email_nao_aparecem_no_repr() -> None:
    decision = _decision(decided_by_name="Gestora")
    shown = repr(_request(email="ana@example.org", name="Ana", decision=decision))
    assert not any(text in shown for text in ("Vigilância", "ana@", "Ana", "Gestora"))


def test_erro_carrega_codigo_estavel() -> None:
    error = AccessRequestError(AccessRequestErrorCode.PENDING)
    assert (error.code, str(error)) == ("access_request_pending", "code=access_request_pending")
