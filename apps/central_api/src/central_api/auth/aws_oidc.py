"""Autorização de tenant no perfil AWS pela membership canônica."""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from cnes_domain.types import TenantId, parse_tenant_id

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import Membership
    from cnes_domain.ports.control_plane import ControlPlanePort
    from cnes_infra.auth.oidc import OidcPrincipal


class MembershipCandidateSource(Protocol):
    def list_candidates(self, user_id: str) -> tuple[str, ...]: ...


class TenantAccessDenied(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class AuthorizedTenant:
    tenant_id: TenantId
    user_id: str
    role: str


class MembershipAuthorizer:
    def __init__(
        self,
        control_plane: "ControlPlanePort",
        candidates: MembershipCandidateSource,
    ) -> None:
        self._control_plane = control_plane
        self._candidates = candidates

    def authorize(self, principal: "OidcPrincipal", requested_tenant_id: str) -> AuthorizedTenant:
        """Returns: tenant autorizado pela membership relida na chave base.

        Raises:
            TenantAccessDenied: tenant em branco, inválido ou membership ausente/divergente.
        """
        tenant_id = _requested_tenant(requested_tenant_id)
        membership = self._control_plane.get_membership(tenant_id, principal.subject)
        if membership is None or not _matches(membership, tenant_id, principal):
            raise TenantAccessDenied("membership_not_active")
        return AuthorizedTenant(
            tenant_id=membership.tenant_id,
            user_id=membership.user_id,
            role=membership.role,
        )

    def list_authorized(self, principal: "OidcPrincipal") -> tuple[AuthorizedTenant, ...]:
        """Returns: tenants cujos candidatos do índice sobrevivem à revalidação na base."""
        tenant_ids = dict.fromkeys(self._candidates.list_candidates(principal.subject))
        grants = (self._authorized_or_none(principal, candidate) for candidate in tenant_ids)
        return tuple(grant for grant in grants if grant is not None)

    def _authorized_or_none(
        self,
        principal: "OidcPrincipal",
        candidate: str,
    ) -> AuthorizedTenant | None:
        try:
            return self.authorize(principal, candidate)
        except TenantAccessDenied:
            return None


def _requested_tenant(raw: str) -> TenantId:
    candidate = raw.strip()
    if not candidate:
        raise TenantAccessDenied("tenant_required")
    try:
        return parse_tenant_id(candidate)
    except ValueError as error:
        raise TenantAccessDenied("tenant_invalid") from error


def _matches(membership: "Membership", tenant_id: TenantId, principal: "OidcPrincipal") -> bool:
    return (
        membership.tenant_id == tenant_id
        and membership.user_id == principal.subject
        and membership.oidc_issuer in (None, principal.issuer)
    )
