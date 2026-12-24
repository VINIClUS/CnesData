"""Regressão: identificadores aceitam só dígitos ASCII (#776)."""

from datetime import UTC, datetime
from re import Pattern

import pytest
from pydantic import ValidationError

from cnes_domain.billing.core.validation import require_competencia
from cnes_domain.control_plane.entities import DatasetVersion
from cnes_domain.kernel.tenant import InvalidTenantError, validate_tenant_id
from cnes_domain.runtime.config import RE_CNPJ_14, RE_COD_MUN_6, RE_IBGE7, validar_formato

_ARABIC_INDIC = str.maketrans("0123456789", "".join(map(chr, range(0x0660, 0x066A))))


@pytest.mark.parametrize("tenant_id", ["354130".translate(_ARABIC_INDIC), "35413\u00b2"])
def test_rejeita_tenant_com_digito_nao_ascii(tenant_id: str) -> None:
    with pytest.raises(InvalidTenantError, match="tenant_invalid"):
        validate_tenant_id(tenant_id)


def test_rejeita_competencia_de_billing_com_digito_nao_ascii() -> None:
    with pytest.raises(ValueError, match="reason=invalid_competencia"):
        require_competencia("2026".translate(_ARABIC_INDIC) + "-09", "competencia")


@pytest.mark.parametrize(
    ("padrao", "valor"),
    [(RE_COD_MUN_6, "354130"), (RE_IBGE7, "3541307"), (RE_CNPJ_14, "55293427000117")],
)
def test_rejeita_configuracao_com_digito_nao_ascii(padrao: Pattern[str], valor: str) -> None:
    with pytest.raises(OSError, match="formato_invalido"):
        validar_formato("VAR", valor.translate(_ARABIC_INDIC), padrao)


def test_rejeita_chave_de_run_manifest_com_digito_nao_ascii() -> None:
    year = "2026".translate(_ARABIC_INDIC)
    values = {
        "tenant_id": "354130",
        "dataset_name": "cnes",
        "version_id": "run-1",
        "run_id": "run-1",
        "run_manifest_key": f"reconciliation/354130/{year}-07/run-1/run-manifest.json",
        "created_at": datetime(2026, 9, 1, tzinfo=UTC),
    }
    with pytest.raises(ValidationError, match="invalid_run_manifest_key"):
        DatasetVersion.model_validate(values)


def test_rejeita_configuracao_com_quebra_de_linha_final() -> None:
    with pytest.raises(OSError, match="formato_invalido"):
        validar_formato("VAR", "354130\n", RE_COD_MUN_6)
