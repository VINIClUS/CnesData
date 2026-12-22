"""Rota BFF que autoriza e entrega documentos serving do Run ativo."""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Path, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from central_api.services.serving_access import ServingUnavailable
from central_api.serving.aws_signed import (
    ServingKeyForbidden,
    ServingSigningUnavailable,
    SignedServingRequest,
)
from cnes_domain.orchestration.source_catalog import build_source_catalog
from cnes_domain.ports.serving import ServingRequest

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from central_api.serving.aws_signed import S3SignedServingAccess
    from cnes_domain.types import TenantId

router = APIRouter(prefix="/api/v1/dashboard/serving", tags=["dashboard-serving"])

_SAFE_SEGMENT = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_ENTITLEMENT_DENIED_CODES = frozenset(
    {"billing_account_missing", "entitlement_denied", "retention_expired"}
)
# The only 422 this route raises is its own string detail; FastAPI's default HTTPValidationError
# would document a list that the str path parameters can never produce.
_DOCUMENT_NAME_INVALID: dict[int | str, dict[str, Any]] = {
    422: {
        "description": "document_name fora do padrão seguro",
        "content": {
            "application/json": {
                "schema": {
                    "type": "object",
                    "properties": {"detail": {"type": "string"}},
                    "required": ["detail"],
                    "additionalProperties": False,
                }
            }
        },
    }
}
_KNOWN_DATASETS = frozenset(
    definition.pipeline_id for definition in build_source_catalog().definitions
)
_NO_STORE = "private, no-store"


@dataclass(frozen=True, slots=True)
class ServingPrincipal:
    tenant_id: TenantId
    user_id: str


@dataclass(frozen=True, slots=True)
class _DocumentPath:
    dataset_name: str
    document_name: str


class ServingEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    url: str = Field(repr=False)
    version_id: str
    expires_in: int


type ServingDelivery = Callable[[ServingPrincipal, _DocumentPath], Response]


def get_serving_principal() -> ServingPrincipal:
    """Falha fechado até a composição fornecer a identidade da sessão."""

    raise HTTPException(status_code=401, detail="auth_required")


def get_serving_delivery() -> ServingDelivery:
    """Falha fechado até a composição fornecer a entrega assinada."""

    raise HTTPException(status_code=503, detail="serving_delivery_not_configured")


def signed_serving_delivery(
    signed: S3SignedServingAccess, clock: Callable[[], datetime]
) -> ServingDelivery:
    """Args: signed: serviço de GET assinado; clock: instante de emissão.
    Returns: Entrega aws por envelope 200 privado, com a URL assinada só no corpo.
    """
    return partial(_envelope_signed, signed, clock)


def _validated_document(
    dataset_name: str,
    document_name: Annotated[str, Path(json_schema_extra={"pattern": _SAFE_SEGMENT.pattern})],
) -> _DocumentPath:
    if dataset_name not in _KNOWN_DATASETS:
        raise HTTPException(status_code=404, detail="dataset_unknown")
    if not _SAFE_SEGMENT.fullmatch(document_name):
        raise HTTPException(status_code=422, detail="document_name_invalid")
    return _DocumentPath(dataset_name=dataset_name, document_name=document_name)


def _serving_request(principal: ServingPrincipal, path: _DocumentPath) -> ServingRequest:
    return ServingRequest(
        user_id=principal.user_id,
        tenant_id=principal.tenant_id,
        dataset_name=path.dataset_name,
    )


def _policy_error(error: ServingUnavailable) -> HTTPException:
    if error.code == "membership_denied":
        return HTTPException(status_code=403, detail="serving_forbidden")
    if error.code in _ENTITLEMENT_DENIED_CODES:
        return HTTPException(status_code=403, detail="serving_entitlement_denied")
    if error.code == "entitlement_unavailable":
        return HTTPException(status_code=503, detail="billing_dependency_unavailable")
    return HTTPException(status_code=503, detail="active_serving_unavailable")


def _envelope_signed(
    signed: S3SignedServingAccess,
    clock: Callable[[], datetime],
    principal: ServingPrincipal,
    path: _DocumentPath,
) -> JSONResponse:
    request = SignedServingRequest(
        access=_serving_request(principal, path),
        relative_name=f"{path.document_name}.json",
    )
    try:
        grant = signed.grant(request, clock())
    except ServingUnavailable as error:
        raise _policy_error(error) from error
    except ServingKeyForbidden as error:
        raise HTTPException(status_code=404, detail="serving_document_not_found") from error
    except ServingSigningUnavailable as error:
        raise HTTPException(status_code=503, detail="active_serving_unavailable") from error
    envelope = ServingEnvelope(
        url=grant.url,
        version_id=grant.version_id,
        expires_in=grant.expires_in,
    )
    headers = {"X-Dataset-Version": grant.version_id, "Cache-Control": _NO_STORE}
    return JSONResponse(envelope.model_dump(), headers=headers)


@router.get("/{dataset_name}/{document_name}", responses=_DOCUMENT_NAME_INVALID)
def read_serving_document(
    path: Annotated[_DocumentPath, Depends(_validated_document)],
    principal: Annotated[ServingPrincipal, Depends(get_serving_principal)],
    deliver: Annotated[ServingDelivery, Depends(get_serving_delivery)],
) -> Response:
    """Entrega o documento serving concedido por envelope com URL assinada."""

    return deliver(principal, path)
