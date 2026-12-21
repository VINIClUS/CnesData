"""TDD de materialize_sia: documentos exatos e deny-list recursiva de PII."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, cast

import pytest
from inline_snapshot import snapshot

from data_processor.sources.sia.contract import SiaContractError
from data_processor.sources.sia.serving import materialize_sia

if TYPE_CHECKING:
    from cnes_contracts.manifests.processing import ReconcileResult

    from .conftest import SiaHarness

_DENY_LIST = (
    "PA_CNSPCN",
    "PRD_CPFPCT",
    "PRD_CNSPCN",
    "BPI_CNSMED",
    "BPI_CPFPCT",
    "BPI_CNSPAC",
    "APA_CPFRES",
    "APA_CPFDIR",
    "APA_CPFPCT",
    "APA_CNSPCT",
    "APA_CNSRES",
    "APA_CNSDIR",
    "APA_CNSEXE",
    "cns_profissional",
    "cns_paciente",
    "cpf",
    "cns",
)


def _materialize(sia: SiaHarness, **overrides: object):
    result: ReconcileResult = sia.reconcile_all()
    return materialize_sia(sia.materialize_request(result, **overrides), sia.store)


def _walk(value: object):
    if isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _walk(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk(item)
    elif isinstance(value, str):
        yield value


def test_materializa_overview_e_by_establishment_iguais_ao_expected(sia: SiaHarness) -> None:
    result = _materialize(sia)

    expected = sia.load_fixture("expected_serving.json")
    assert [document.document_name for document in result.documents] == [
        "by-establishment",
        "overview",
    ]
    for manifest, document in zip(result.manifests, result.documents, strict=True):
        assert manifest.object_key == (f"serving/354130/run-sia-1/{document.document_name}.json")
        assert manifest.schema_version == f"sia-{document.document_name}-v1"
        assert (
            json.loads(sia.store.objects[manifest.object_key]) == expected[document.document_name]
        )


def test_grava_somente_os_dois_documentos_de_serving(sia: SiaHarness) -> None:
    request = sia.materialize_request(sia.reconcile_all())

    materialize_sia(request, sia.store)

    serving = {key for key in sia.store.objects if key.startswith("serving/")}
    assert serving == set(request.target_keys)


def test_documentos_declaram_dataset_sia(sia: SiaHarness) -> None:
    result = _materialize(sia)

    assert {cast("str", document.payload["dataset"]) for document in result.documents} == {"sia"}


def test_serving_nao_contem_campo_da_deny_list(sia: SiaHarness) -> None:
    result = _materialize(sia)

    denied = {name.lower() for name in _DENY_LIST}
    for manifest in result.manifests:
        document = json.loads(sia.store.objects[manifest.object_key])
        tokens = {token.lower() for token in _walk(document)}
        assert tokens.isdisjoint(denied)
        assert not any("cns" in token or "cpf" in token for token in tokens)


def test_serving_nao_vaza_cns_das_fixtures_raw(sia: SiaHarness) -> None:
    result = _materialize(sia)

    identifiers = {
        value.strip()
        for rows in sia.load_fixture("raw_rows.json").values()
        for row in rows
        for column, value in row.items()
        if ("cns" in column or "cpf" in column) and value and value.strip()
    }
    assert identifiers
    for manifest in result.manifests:
        body = sia.store.objects[manifest.object_key].decode("utf-8")
        assert not any(identifier in body for identifier in identifiers)


def test_missing_sources_chegam_ao_overview(sia: SiaHarness) -> None:
    result = _materialize(sia, missing_sources=("SIA_BPIHST",))

    overview = next(item for item in result.documents if item.document_name == "overview")
    assert overview.payload["missing_sources"] == ["SIA_BPIHST"]


def test_bytes_de_serving_sao_idempotentes(sia: SiaHarness) -> None:
    request = sia.materialize_request(sia.reconcile_all())

    first = materialize_sia(request, sia.store)
    second = materialize_sia(request, sia.store)

    assert first == second


def test_rejeita_targets_fora_do_layout(sia: SiaHarness) -> None:
    request = sia.materialize_request(
        sia.reconcile_all(), target_keys=("serving/354130/run-sia-1/overview.json",)
    )

    with pytest.raises(SiaContractError, match="sia_serving_targets_invalid"):
        materialize_sia(request, sia.store)


_SERVING_SNAPSHOT = snapshot(
    {
        "serving/354130/run-sia-1/by-establishment.json": {
            "schema_version": "sia-by-establishment-v1",
            "tenant_id": "354130",
            "run_id": "run-sia-1",
            "generated_at": "2026-02-01T04:00:00Z",
            "dataset": "sia",
            "competencia": "2026-01",
            "estabelecimentos": [
                {
                    "cnes": "0077485",
                    "totais_por_fonte": {
                        "SIA_APA": {
                            "linhas": 1,
                            "quantidade": 3,
                            "valor_aprovado_cents": 45000,
                        },
                        "SIA_BPI": {"linhas": 0, "quantidade": 0, "valor_aprovado_cents": None},
                        "SIA_BPIHST": {
                            "linhas": 0,
                            "quantidade": 0,
                            "valor_aprovado_cents": None,
                        },
                    },
                    "divergencias": {
                        "candidato_duplicado_bpi_bpihst": 0,
                        "referencia_sigtap_vazia": 0,
                        "procedimento_desconhecido": 0,
                    },
                },
                {
                    "cnes": "2077485",
                    "totais_por_fonte": {
                        "SIA_APA": {
                            "linhas": 2,
                            "quantidade": 2,
                            "valor_aprovado_cents": 30000,
                        },
                        "SIA_BPI": {"linhas": 1, "quantidade": 3, "valor_aprovado_cents": None},
                        "SIA_BPIHST": {
                            "linhas": 2,
                            "quantidade": 5,
                            "valor_aprovado_cents": None,
                        },
                    },
                    "divergencias": {
                        "candidato_duplicado_bpi_bpihst": 1,
                        "referencia_sigtap_vazia": 0,
                        "procedimento_desconhecido": 0,
                    },
                },
                {
                    "cnes": "2077493",
                    "totais_por_fonte": {
                        "SIA_APA": {
                            "linhas": 1,
                            "quantidade": 2147483647,
                            "valor_aprovado_cents": 9000000000,
                        },
                        "SIA_BPI": {"linhas": 1, "quantidade": 1, "valor_aprovado_cents": None},
                        "SIA_BPIHST": {
                            "linhas": 0,
                            "quantidade": 0,
                            "valor_aprovado_cents": None,
                        },
                    },
                    "divergencias": {
                        "candidato_duplicado_bpi_bpihst": 0,
                        "referencia_sigtap_vazia": 0,
                        "procedimento_desconhecido": 1,
                    },
                },
            ],
        },
        "serving/354130/run-sia-1/overview.json": {
            "schema_version": "sia-overview-v1",
            "tenant_id": "354130",
            "run_id": "run-sia-1",
            "generated_at": "2026-02-01T04:00:00Z",
            "dataset": "sia",
            "competencia": "2026-01",
            "totais_por_fonte": {
                "SIA_APA": {
                    "linhas": 4,
                    "quantidade": 2147483652,
                    "valor_aprovado_cents": 9000075000,
                },
                "SIA_BPI": {"linhas": 2, "quantidade": 4, "valor_aprovado_cents": None},
                "SIA_BPIHST": {"linhas": 2, "quantidade": 5, "valor_aprovado_cents": None},
            },
            "divergencias": {
                "candidato_duplicado_bpi_bpihst": 1,
                "referencia_sigtap_vazia": 0,
                "procedimento_desconhecido": 1,
            },
            "kpis": {
                "candidato_duplicado_bpi_bpihst": 1,
                "datas_invalidas_normalizadas": 1,
                "linhas_dim_municipio": 3,
                "linhas_dim_sigtap": 2,
                "linhas_sia_apa": 4,
                "linhas_sia_bpi": 2,
                "linhas_sia_bpihst": 2,
                "procedimento_desconhecido": 1,
                "qualidade_dim_municipio": 3,
                "qualidade_dim_sigtap": 3,
                "qualidade_sia_apa": 3,
                "qualidade_sia_bpi": 2,
                "qualidade_sia_bpihst": 1,
                "quantidade_total": 2147483661,
                "referencia_sigtap_vazia": 0,
                "valor_aprovado_cents_total": 9000075000,
            },
            "missing_sources": [],
        },
    }
)


def test_documentos_serving_conferem_com_o_snapshot_inline(sia: SiaHarness) -> None:
    result = _materialize(sia)

    documentos = {
        manifest.object_key: json.loads(sia.store.objects[manifest.object_key])
        for manifest in result.manifests
    }

    assert documentos == _SERVING_SNAPSHOT
