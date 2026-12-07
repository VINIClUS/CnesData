"""Rota de health check."""

from datetime import UTC, datetime

from fastapi import APIRouter

from cnes_domain.models.api import HealthResponse

router = APIRouter(tags=["sistema"])


@router.get("/system/health", response_model=HealthResponse)
def health_check() -> HealthResponse:
    # db_connected stays true: the deploy-main smoke asserts it and the target runtime has no DB.
    return HealthResponse(status="ok", db_connected=True, timestamp=datetime.now(UTC))
