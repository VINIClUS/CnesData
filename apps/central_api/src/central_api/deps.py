"""Dependências compartilhadas da API (engine, autenticação, composição por perfil)."""
from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from hashlib import sha256
from hmac import compare_digest
from typing import TYPE_CHECKING, Protocol, cast

import httpx
from boto3.session import Session
from fastapi import Header, HTTPException
from starlette.requests import Request  # noqa: TC002 - needed at runtime by FastAPI

from central_api.activation import (
    aws_activation_gate,
    local_activation_gate,
    session_principal,
)
from central_api.agent_runtime import (
    aws_agent_stores,
    install_agent_auth,
    local_agent_stores,
    sqlite_control_plane,
)
from central_api.billing_deps import install_billing
from central_api.composition import build_runtime
from cnes_infra import config
from cnes_infra.auth.oidc import OidcVerifier
from cnes_infra.aws import (
    AwsRuntimeConfigurationError,
    AwsRuntimeSettings,
    CredentialAdoption,
    register_signing_observer,
    require_process_credentials,
    watch_credentials,
)
from cnes_infra.aws.settings import production_policy_enabled
from cnes_infra.observability.json_logging import configure_json_stdout

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Mapping

    from botocore.client import BaseClient
    from fastapi import FastAPI

    from central_api.composition import AwsApiServices, RuntimeComponents
    from central_api.routes.serving import ServingPrincipal
    from cnes_domain.ports.control_plane import ControlPlanePort, TypedRawQueryPort
    from cnes_domain.profiles import ProfileSettings
    from cnes_infra.auth.local_auth import LocalAuthService

    class _RawQueryControlPlane(ControlPlanePort, TypedRawQueryPort, Protocol):
        pass

logger = logging.getLogger(__name__)

_OIDC_HTTP_TIMEOUT_SECONDS = 5.0


def require_admin_token(x_admin_token: str | None = Header(None)) -> None:
    if not config.ADMIN_TOKEN:
        raise HTTPException(status_code=503, detail="admin_disabled")
    if not compare_digest(
        (x_admin_token or "").encode(), config.ADMIN_TOKEN.encode(),
    ):
        raise HTTPException(status_code=401, detail="admin_token_required")


def _requested_profile() -> str:
    return os.environ.get("PROFILE", "").strip().lower()


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _build_local_state(app: FastAPI) -> None:
    """Compõe uma única vez o grafo SQLite/filesystem do profile local."""

    from central_api.services.national_ingestion import NationalIngestionService
    from central_api.services.raw_upload import RawUploadService
    from cnes_domain.profiles import parse_profile
    from cnes_infra.ingestion import DatasusCnesFtpTransport, DatasusCnesRawAdapter

    settings = parse_profile(os.environ)
    session = Session()
    runtime = build_runtime("local", os.environ, session)
    app.state.runtime = runtime
    app.state.settings = settings
    app.state.control_plane = runtime.control_plane
    app.state.raw_query = runtime.control_plane
    app.state.object_store = runtime.object_store
    app.state.raw_ingestion = runtime.raw_ingestion
    app.state.run_planning = runtime.run_planning
    app.state.source_catalog = runtime.source_catalog
    app.state.audit_sink = runtime.audit_sink
    app.state.executor = runtime.executor
    app.state.raw_upload = RawUploadService(runtime.control_plane, runtime.object_store, _utc_now)
    app.state.national_ingestion = NationalIngestionService(
        cast("_RawQueryControlPlane", runtime.control_plane),
        DatasusCnesRawAdapter(DatasusCnesFtpTransport(), runtime.object_store, _utc_now),
        runtime.raw_ingestion,
        _utc_now,
    )
    _install_edge_overrides(app)
    from central_api.routes.raw_jobs import get_edge_identity

    app.dependency_overrides[get_edge_identity] = local_edge_identity
    _install_local_auth_and_serving(app, runtime, settings)
    stores = local_agent_stores(sqlite_control_plane(runtime.control_plane), settings.state_db)
    install_agent_auth(app, stores, os.environ)
    install_billing(app, runtime, session)
    logger.info(
        "local_profile_composed tenant_id=%s data_dir=%s",
        settings.tenant_id,
        settings.data_dir,
    )


def _install_edge_overrides(app: FastAPI) -> None:
    from central_api.routes.raw_jobs import (
        get_control_plane,
        get_raw_ingestion_service,
        get_raw_upload_service,
    )

    app.dependency_overrides[get_control_plane] = lambda: app.state.control_plane
    app.dependency_overrides[get_raw_upload_service] = lambda: app.state.raw_upload
    app.dependency_overrides[get_raw_ingestion_service] = lambda: app.state.raw_ingestion


def _serving_principal_resolver(
    auth_service: LocalAuthService,
) -> Callable[[Request], ServingPrincipal]:
    from central_api.routes.serving import ServingPrincipal

    def _resolve(request: Request) -> ServingPrincipal:
        principal = session_principal(auth_service, request)
        return ServingPrincipal(tenant_id=principal.tenant_id, user_id=principal.user_id)

    return _resolve


def _install_edge_identity(app: FastAPI) -> None:
    from central_api.agent_auth import edge_identity_from_cert
    from central_api.ratelimit import trusted_proxy_configured
    from central_api.routes.raw_jobs import get_edge_identity

    if not trusted_proxy_configured():
        logger.warning("edge_identity trusted_proxy_cidrs=empty")
    app.dependency_overrides[get_edge_identity] = edge_identity_from_cert


def local_edge_identity(request: Request):
    from central_api.schemas.raw_api import EdgeIdentity

    token = os.environ.get("RAW_LOCAL_TOKEN", "")
    presented = request.headers.get("X-Raw-Token", "")
    agent_id = request.headers.get("X-Raw-Agent-Id", "")
    tenant_id = os.environ.get("TENANT_ID", "")
    if not token:
        raise HTTPException(status_code=503, detail="raw_local_token_disabled")
    if not presented or not compare_digest(presented, token):
        raise HTTPException(status_code=401, detail="raw_local_token_required")
    if not agent_id or not tenant_id:
        raise HTTPException(status_code=400, detail="raw_local_identity_required")
    fingerprint = sha256(f"local:{tenant_id}:{agent_id}:{token}".encode()).hexdigest()
    return EdgeIdentity(
        tenant_id=tenant_id, agent_id=agent_id, certificate_fingerprint=fingerprint,
    )


def _install_local_auth_and_serving(
    app: FastAPI, runtime: RuntimeComponents, settings: ProfileSettings
) -> None:
    from central_api.composition import entitled_serving_access
    from central_api.routes import local_auth, oauth, serving
    from central_api.services.serving_access import LocalServingAccess
    from cnes_infra.auth.local_auth import LocalAuthDependencies, LocalAuthService
    from cnes_infra.auth.local_credentials import LocalCredentialStore

    credentials = LocalCredentialStore(settings.state_db)
    credentials.initialize()
    auth_service = LocalAuthService(
        LocalAuthDependencies(credentials, runtime.control_plane, settings), _utc_now
    )
    serving_access = LocalServingAccess(runtime.control_plane, runtime.object_store)
    if runtime.billing_gates is not None:
        serving_access = entitled_serving_access(
            runtime.control_plane, runtime.object_store, runtime.billing_gates,
        )
    app.state.local_auth_service = auth_service
    app.state.serving_access = serving_access
    app.dependency_overrides[local_auth.get_local_auth_service] = lambda: auth_service
    app.dependency_overrides[serving.get_serving_access] = lambda: serving_access
    app.dependency_overrides[serving.get_serving_object_store] = lambda: runtime.object_store
    app.dependency_overrides[serving.get_serving_principal] = _serving_principal_resolver(
        auth_service
    )
    gate = local_activation_gate(auth_service)
    app.dependency_overrides[oauth.get_activation_gate] = lambda: gate


def _reject_raw_backend(values: Mapping[str, str]) -> None:
    # PROFILE=aws uses only the provider chain; the VPS raw path (#294) carries static keys.
    if values.get("RAW_BACKEND") or any(name.startswith("RAW_AWS_") for name in values):
        raise AwsRuntimeConfigurationError("raw_backend=forbidden")


def _serving_principal_from_state(request: Request) -> ServingPrincipal:
    from central_api.routes.serving import ServingPrincipal

    principal = getattr(request.state, "principal", None)
    authorized = getattr(request.state, "authorized_tenant", None)
    if principal is None or authorized is None:
        raise HTTPException(status_code=401, detail="auth_required")
    return ServingPrincipal(tenant_id=authorized.tenant_id, user_id=principal.subject)


def _install_aws_serving(app: FastAPI, runtime: RuntimeComponents) -> None:
    from central_api.routes import serving

    services = cast("AwsApiServices", runtime.services)
    delivery = serving.signed_serving_delivery(services.serving_access, _utc_now)
    app.dependency_overrides[serving.get_serving_principal] = _serving_principal_from_state
    app.dependency_overrides[serving.get_serving_delivery] = lambda: delivery


def _install_aws_agents(
    app: FastAPI, runtime: RuntimeComponents, session: Session, settings: AwsRuntimeSettings,
) -> None:
    from central_api.routes.oauth import get_activation_gate
    from central_api.services.raw_upload import RawUploadService

    client = cast("BaseClient", session.client(  # pyright: ignore[reportUnknownMemberType]
        "dynamodb", region_name=settings.region, endpoint_url=settings.dynamodb_endpoint_url,
    ))
    install_agent_auth(app, aws_agent_stores(client, settings.control_plane_table), os.environ)
    app.state.control_plane = runtime.control_plane
    app.state.raw_ingestion = runtime.raw_ingestion
    app.state.raw_upload = RawUploadService(runtime.control_plane, runtime.object_store, _utc_now)
    _install_edge_overrides(app)
    _install_edge_identity(app)
    services = cast("AwsApiServices", runtime.services)
    gate = aws_activation_gate(services.membership_authorizer)
    app.dependency_overrides[get_activation_gate] = lambda: gate


def _adopt_process_credentials(app: FastAPI, session: Session) -> CredentialAdoption:
    adoption = CredentialAdoption(require_process_credentials(session))
    # Clients copy the session event emitter on creation: the observer must precede them.
    register_signing_observer(session, adoption)
    adoption.observe()
    app.state.aws_credential_adoption = adoption
    return adoption


def _start_watcher(adoption: CredentialAdoption | None) -> asyncio.Task[None] | None:
    if adoption is None:
        return None
    return asyncio.create_task(watch_credentials(adoption))


async def _stop_watcher(watcher: asyncio.Task[None] | None) -> None:
    if watcher is None:
        return
    watcher.cancel()
    with suppress(asyncio.CancelledError):
        await watcher


@asynccontextmanager
async def _aws_lifespan(app: FastAPI) -> AsyncGenerator[None]:
    production = production_policy_enabled(os.environ)
    if production:
        configure_json_stdout("central-api")
    _reject_raw_backend(os.environ)
    settings = AwsRuntimeSettings.from_mapping(os.environ)
    session = Session(region_name=settings.region)
    adoption = _adopt_process_credentials(app, session) if production else None
    runtime = build_runtime("aws", os.environ, session)
    install_billing(app, runtime, session)
    from central_api.routes.readiness import sts_readiness

    app.state.sts_readiness = sts_readiness(session, settings)
    http_client = httpx.Client(timeout=_OIDC_HTTP_TIMEOUT_SECONDS)
    watcher: asyncio.Task[None] | None = None
    try:
        app.state.runtime = runtime
        app.state.oidc_verifier = OidcVerifier(
            settings.oidc_issuer, settings.oidc_audience, http_client,
        )
        _install_aws_serving(app, runtime)
        _install_aws_agents(app, runtime, session, settings)
        logger.info("aws_profile_composed region=%s", settings.region)
        watcher = _start_watcher(adoption)
        yield
    finally:
        http_client.close()
        await _stop_watcher(watcher)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Raises: ValueError code=profile_required quando PROFILE não é local nem aws."""
    profile = _requested_profile()
    if profile == "local":
        _build_local_state(app)
        yield
        return
    if profile != "aws":
        raise ValueError("code=profile_required")
    async with _aws_lifespan(app):
        yield
