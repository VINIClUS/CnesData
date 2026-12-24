from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from central_api.routes.serving import (
    ServingPrincipal,
    get_serving_delivery,
    get_serving_principal,
    router,
    signed_serving_delivery,
)
from central_api.services.serving_access import ServingUnavailable
from central_api.serving.aws_signed import (
    ServingKeyForbidden,
    ServingSigningUnavailable,
    SignedServingGrant,
    SignedServingRequest,
)
from cnes_domain.kernel.types import TenantId
from cnes_domain.ports.serving import ServingRequest

if TYPE_CHECKING:
    from central_api.serving.aws_signed import S3SignedServingAccess

TENANT = TenantId("354130")
RUN_ID = "run-1"
DOCUMENT = "overview"
KEY = f"serving/{TENANT}/{RUN_ID}/{DOCUMENT}.json"


def principal(**updates: Any) -> ServingPrincipal:
    values: dict[str, Any] = {"tenant_id": TENANT, "user_id": "user-1"}
    return ServingPrincipal(**(values | updates))


@pytest.mark.parametrize(
    ("provider", "status"),
    [(get_serving_principal, 401), (get_serving_delivery, 503)],
)
def test_provider_nao_configurado_falha_fechado(provider, status: int) -> None:
    with pytest.raises(HTTPException) as captured:
        provider()

    assert captured.value.status_code == status


def test_provider_nao_configurado_falha_fechado_na_rota() -> None:
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_serving_principal] = principal

    response = TestClient(app).get(f"/api/v1/dashboard/serving/cnes/{DOCUMENT}")

    assert response.status_code == 503
    assert response.json() == {"detail": "serving_delivery_not_configured"}


NOW = datetime(2026, 9, 27, 12, tzinfo=UTC)
SIGNED_URL = f"https://signed.example.test/{KEY}?X-Amz-Signature=abc"


def signed_grant() -> SignedServingGrant:
    return SignedServingGrant(
        version_id=RUN_ID,
        run_id=RUN_ID,
        object_key=KEY,
        url=SIGNED_URL,
        expires_at=NOW + timedelta(seconds=300),
        expires_in=300,
    )


class Signed:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls: list[tuple[SignedServingRequest, datetime]] = []

    def grant(self, request: SignedServingRequest, now: datetime) -> SignedServingGrant:
        self.calls.append((request, now))
        if self.error is not None:
            raise self.error
        return signed_grant()


def signed_client(signed: Signed, current: ServingPrincipal) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_serving_principal] = lambda: current
    app.dependency_overrides[get_serving_delivery] = lambda: signed_serving_delivery(
        cast("S3SignedServingAccess", signed),
        lambda: NOW,
    )
    return TestClient(app)


def expected_request() -> SignedServingRequest:
    return SignedServingRequest(
        access=ServingRequest(user_id="user-1", tenant_id=TENANT, dataset_name="cnes"),
        relative_name=f"{DOCUMENT}.json",
    )


def test_rota_aws_entrega_envelope_privado_sem_tenant_na_url(caplog) -> None:
    signed = Signed()
    caplog.set_level("DEBUG")

    response = signed_client(signed, principal()).get(
        f"/api/v1/dashboard/serving/cnes/{DOCUMENT}",
        follow_redirects=False,
    )

    assert response.status_code == 200
    assert response.json() == {"url": SIGNED_URL, "version_id": RUN_ID, "expires_in": 300}
    assert "location" not in response.headers
    assert response.headers["x-dataset-version"] == RUN_ID
    assert response.headers["cache-control"] == "private, no-store"
    assert "tenant" not in response.request.url.query.decode()
    assert signed.calls == [(expected_request(), NOW)]
    assert SIGNED_URL not in caplog.text
    assert KEY not in caplog.text


def test_rota_aws_ignora_tenant_e_chave_da_query() -> None:
    signed = Signed()

    response = signed_client(signed, principal()).get(
        f"/api/v1/dashboard/serving/cnes/{DOCUMENT}",
        params={"tenant_id": "999999", "key": "serving/999999/run-9/overview.json"},
        follow_redirects=False,
    )

    assert response.status_code == 200
    assert signed.calls == [(expected_request(), NOW)]


def test_rota_aws_valida_documento_antes_de_assinar() -> None:
    signed = Signed()

    response = signed_client(signed, principal()).get(
        "/api/v1/dashboard/serving/cnes/overview.json",
        follow_redirects=False,
    )

    assert response.status_code == 422
    assert signed.calls == []


@pytest.mark.parametrize("dataset", ["demo", "test", "CNES"])
def test_rota_aws_dataset_fora_do_catalogo_retorna_404_antes_de_assinar(dataset: str) -> None:
    signed = Signed()

    response = signed_client(signed, principal()).get(
        f"/api/v1/dashboard/serving/{dataset}/{DOCUMENT}",
        follow_redirects=False,
    )

    assert response.status_code == 404
    assert response.json() == {"detail": "dataset_unknown"}
    assert "location" not in response.headers
    assert signed.calls == []


@pytest.mark.parametrize(
    ("error", "status", "detail"),
    [
        (ServingUnavailable("membership_denied"), 403, "serving_forbidden"),
        (ServingUnavailable("run_manifest_missing"), 503, "active_serving_unavailable"),
        (ServingKeyForbidden("serving_key_forbidden"), 404, "serving_document_not_found"),
        (ServingSigningUnavailable("serving_object_missing"), 503, "active_serving_unavailable"),
        (ServingSigningUnavailable("serving_signing_failed"), 503, "active_serving_unavailable"),
    ],
    ids=["membership", "policy", "chave-fora-do-grant", "objeto-ausente", "assinatura"],
)
def test_rota_aws_mapeia_falhas_sem_redirect(
    error: Exception,
    status: int,
    detail: str,
) -> None:
    response = signed_client(Signed(error), principal()).get(
        f"/api/v1/dashboard/serving/cnes/{DOCUMENT}",
        follow_redirects=False,
    )

    assert response.status_code == status
    assert response.json() == {"detail": detail}
    assert "location" not in response.headers


def test_rota_aws_document_name_com_traversal_nao_assina() -> None:
    signed = Signed()
    app_client = signed_client(signed, principal())

    escaped = app_client.get("/api/v1/dashboard/serving/cnes/..%2Fsecret")
    literal = app_client.get("/api/v1/dashboard/serving/cnes/..")

    assert escaped.status_code == 404
    assert literal.status_code == 404
    assert signed.calls == []
