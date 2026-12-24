"""Fachada de cnes_domain.kernel."""

from cnes_domain.kernel.tenant import get_tenant_id, set_tenant_id
from cnes_domain.kernel.types import TenantId, parse_tenant_id
from cnes_domain.kernel.validators import (
    require_competencia,
    require_key_component,
    require_non_blank,
)

__all__ = (
    "TenantId",
    "get_tenant_id",
    "parse_tenant_id",
    "require_competencia",
    "require_key_component",
    "require_non_blank",
    "set_tenant_id",
)
