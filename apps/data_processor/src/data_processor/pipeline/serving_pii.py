"""Pós-condição de PII sobre todo documento de serving antes da escrita."""

from __future__ import annotations

import json
from dataclasses import dataclass
from io import BytesIO
from typing import TYPE_CHECKING, Final, cast

from data_processor.orchestration.attempt_store import AttemptObjectStore

if TYPE_CHECKING:
    from typing import BinaryIO

    from cnes_domain.ports.object_store import ObjectStat

PII_DENY_LIST: Final[frozenset[str]] = frozenset(
    {
        "AH_PACIENTE_NOME",
        "AH_PACIENTE_NOME_MAE",
        "AH_PACIENTE_NOME_RESP",
        "AH_PACIENTE_DT_NASCIMENTO",
        "AH_PACIENTE_IDENT_DOC",
        "AH_PACIENTE_NUMERO_CNS",
        "AH_PACIENTE_NUMERO_DOC",
        "AH_PACIENTE_LOGR",
        "AH_PACIENTE_LOGR_BAIRRO",
        "AH_PACIENTE_LOGR_CEP",
        "AH_PACIENTE_LOGR_COMPL",
        "AH_PACIENTE_LOGR_NUMERO",
        "AH_PACIENTE_LOGR_UF",
        "AH_PACIENTE_TIPO_LOGR",
        "AH_PACIENTE_TEL_DDD",
        "AH_PACIENTE_TEL_NUM",
        "AH_PRONTUARIO",
        "AH_MED_SOL_DOC",
        "AH_MED_RESP_DOC",
        "AH_AUTORIZADOR_DOC",
        "AH_DIR_CLINICO_DOC",
        "AH_GESTOR_DOC",
        "AH_ACDTRAB_CNPJ_EMP",
        "PA_PF_DOC",
        "PA_CREDITO_DOC",
        "PA_PJ_DOC",
        "PACIENTE_NOME",
        "PACIENTE_CNS",
        "PACIENTE_DT_NASCIMENTO",
        "MED_SOL_DOC",
        "MED_RESP_DOC",
        "DOC_EXEC",
        "paciente_nome",
        "paciente_cns",
        "cpf",
        "data_nascimento",
    }
)

_CANONICAL = (
    "cpf",
    "cpf_hash",
    "cns",
    "cns_profissional",
    "nome",
    "nome_profissional",
    "nome_social",
    "data_nascimento",
    "cpf_prof",
    "cod_cns",
    "nome_prof",
    "data_nasc",
    "prd_cnsmed",
    "prd_cnspac",
    "prd_nmpac",
    "prd_dtnasc",
    "bpi_cnsmed",
    "apa_cnsexe",
)
_DENIED = frozenset(name.lower() for name in (*PII_DENY_LIST, *_CANONICAL))
_CONTACT_SUFFIX = "_pcnte"
_CNES_COUNTS_KEY = "divergence_counts"
_CNES_COUNTED_FIELDS = frozenset({"CPF", "NOME_PROFISSIONAL", "NOME_SOCIAL"})


def assert_no_pii(value: object) -> None:
    """Args: value: documento JSON.
    Raises: ValueError: nome de campo PII em qualquer nível.
    """
    if isinstance(value, dict):
        for key, child in cast("dict[str, object]", value).items():
            name = key.lower()
            if name in _DENIED or name.endswith(_CONTACT_SUFFIX):
                raise ValueError(f"pii_field_in_serving field={key}")
            assert_no_pii(child)
    elif isinstance(value, list):
        for child in cast("list[object]", value):
            assert_no_pii(child)


def _without_cnes_counts(document: dict[str, object]) -> dict[str, object]:
    counts = document.get(_CNES_COUNTS_KEY)
    if not isinstance(counts, dict):
        return document
    kept = {
        key: count
        for key, count in cast("dict[str, object]", counts).items()
        if key not in _CNES_COUNTED_FIELDS or type(count) is not int
    }
    return {**document, _CNES_COUNTS_KEY: kept}


@dataclass(frozen=True)
class ServingAttemptStore(AttemptObjectStore):
    dataset_name: str = ""

    def put(self, key: str, body: BinaryIO, expected_sha256: str) -> ObjectStat:
        payload = body.read()
        document = cast("dict[str, object]", json.loads(payload))
        if self.dataset_name == "cnes":
            document = _without_cnes_counts(document)
        assert_no_pii(document)
        return super().put(key, BytesIO(payload), expected_sha256)
