"""Tipos de domínio NewType sobre str e seus smart constructors."""

from typing import NewType

from cnes_domain.validators import require_key_component

TenantId = NewType("TenantId", str)


def parse_tenant_id(raw: str) -> TenantId:
    """Valida o tenant como componente de chave do control plane e do object store.

    Raises:
        ValueError: `blank_value` ou `invalid_key_component`.
    """
    return TenantId(require_key_component(raw))
