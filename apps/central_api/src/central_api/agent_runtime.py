"""Composição de device flow, certificados, refresh e leads nos perfis local e aws."""
from __future__ import annotations

import logging
import secrets
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, cast
from uuid import uuid4

from cnes_infra import config
from cnes_infra.auth import AccessTokenStore, CertAuthority, DeviceCodeStore
from cnes_infra.auth.dynamodb_certificates import DynamoDBCertificateRegister
from cnes_infra.auth.dynamodb_refresh_tokens import DynamoDBRefreshTokenStore
from cnes_infra.auth.sqlite_certificates import SQLiteCertificateRegister
from cnes_infra.auth.sqlite_refresh_tokens import SQLiteRefreshTokenStore
from cnes_infra.public_leads import DynamoDBPublicLeadStore, SQLitePublicLeadStore

if TYPE_CHECKING:
    from collections.abc import Mapping

    from botocore.client import BaseClient
    from fastapi import FastAPI

    from cnes_domain.auth.certificates import CertificateRegisterPort
    from cnes_domain.ports.public_leads import PublicLeadStore
    from cnes_domain.ports.refresh_tokens import RefreshTokenStore
    from cnes_infra.control_plane.sqlite_adapter import SQLiteControlPlane

logger = logging.getLogger(__name__)

_SQLITE_TIMEOUT_SECONDS = 5.0
_REFRESH_SCHEMA = """
CREATE TABLE IF NOT EXISTS auth_refresh_tokens (
    token_sha256 TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    machine_fingerprint TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    last_used_at TEXT,
    revoked_at TEXT,
    version INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, token_sha256)
)
"""


@dataclass(frozen=True, slots=True)
class AgentStores:
    certificates: CertificateRegisterPort
    refresh_tokens: RefreshTokenStore
    public_leads: PublicLeadStore


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _new_refresh_secret() -> str:
    return secrets.token_urlsafe(32)


def _sqlite_connect(database_path: Path) -> sqlite3.Connection:
    return sqlite3.connect(database_path, timeout=_SQLITE_TIMEOUT_SECONDS)


def _create_refresh_schema(database_path: Path) -> None:
    with closing(_sqlite_connect(database_path)) as connection, connection:
        connection.execute(_REFRESH_SCHEMA)


def local_agent_stores(control_plane: SQLiteControlPlane, state_db: Path) -> AgentStores:
    """Args: control_plane: plano SQLite do perfil local; state_db: arquivo SQLite do estado.
    Returns: Registro de certificados, refresh e leads no mesmo SQLite.
    """
    _create_refresh_schema(state_db)
    leads = SQLitePublicLeadStore(state_db, _utc_now, uuid4)
    leads.initialize()
    return AgentStores(
        certificates=SQLiteCertificateRegister(control_plane),
        refresh_tokens=SQLiteRefreshTokenStore(
            partial(_sqlite_connect, state_db), _new_refresh_secret,
        ),
        public_leads=leads,
    )


def aws_agent_stores(client: BaseClient, table_name: str) -> AgentStores:
    """Args: client: DynamoDB da sessão do lifespan; table_name: tabela do control plane.
    Returns: Registro de certificados, refresh e leads na tabela do control plane.
    """
    return AgentStores(
        certificates=DynamoDBCertificateRegister(client, table_name),
        refresh_tokens=DynamoDBRefreshTokenStore(client, table_name, _new_refresh_secret),
        public_leads=DynamoDBPublicLeadStore(client, table_name, _utc_now, uuid4),
    )


def _cert_authority(values: Mapping[str, str]) -> CertAuthority | None:
    cert_path = values.get("AUTH_CA_CERT_PATH", "")
    key_path = values.get("AUTH_CA_KEY_PATH", "")
    if not cert_path or not key_path:
        logger.warning("cert_authority_unavailable reason=paths_missing")
        return None
    return CertAuthority(
        root_cert_pem=Path(cert_path).read_bytes(),
        root_key_pem=Path(key_path).read_bytes(),
    )


def install_agent_auth(app: FastAPI, stores: AgentStores, values: Mapping[str, str]) -> None:
    """Args: app: aplicação; stores: adapters do perfil; values: ambiente do processo."""
    state = app.state
    state.certificates = stores.certificates
    state.refresh_tokens = stores.refresh_tokens
    state.public_leads = stores.public_leads
    state.device_code_store = DeviceCodeStore()
    state.access_token_store = AccessTokenStore()
    state.cert_authority = _cert_authority(values)
    state.verification_uri = values.get("AUTH_DEVICE_VERIFICATION_URI", "")
    state.access_token_ttl = config.AUTH_ACCESS_TOKEN_TTL
    state.device_code_ttl = config.AUTH_DEVICE_CODE_TTL
    state.cert_ttl_days = config.AUTH_CERT_TTL_DAYS


def sqlite_control_plane(control_plane: object) -> SQLiteControlPlane:
    """Returns: o control plane do perfil local, tipado como SQLite."""
    return cast("SQLiteControlPlane", control_plane)
