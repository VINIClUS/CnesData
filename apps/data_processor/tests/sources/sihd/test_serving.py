"""TDD de materialize_sihd: overview agregado igual a fixture e sem PII."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, cast

import polars as pl
import pytest
from inline_snapshot import snapshot

from apps.data_processor.tests.sources.sihd import (
    COMPETENCIA,
    NOW,
    RUN_ID,
    TENANT,
    FakeObjectStore,
    load_json,
    normalize_all,
    normalize_request,
    put_raw,
    raw_rows,
    raw_spec,
    reconcile_request,
)
from cnes_contracts.manifests.processing import MaterializeRequest
from data_processor.pipeline.serving_pii import assert_no_pii
from data_processor.sources.sihd.contract import PII_DENY_LIST
from data_processor.sources.sihd.normalize import normalize_sihd
from data_processor.sources.sihd.reconcile import reconcile_sihd
from data_processor.sources.sihd.serving import materialize_sihd

if TYPE_CHECKING:
    from cnes_domain.ports.object_store import ObjectStat

_TARGET = f"serving/{TENANT}/{RUN_ID}/overview.json"


def _request(store: FakeObjectStore, target_key: str = _TARGET) -> MaterializeRequest:
    reconciled = reconcile_sihd(reconcile_request(normalize_all(store)), store)
    return MaterializeRequest(
        tenant_id=TENANT,
        competencia=COMPETENCIA,
        run_id=RUN_ID,
        unit_id="unit-materialize",
        attempt=1,
        reconciliation_manifest=reconciled.reconciliation_manifest,
        divergence_manifest=reconciled.divergence_manifest,
        missing_sources=(),
        target_keys=(target_key,),
        generated_at=NOW,
    )


def _walk(value: object) -> list[str]:
    if isinstance(value, dict):
        return [item for key, child in value.items() for item in (key, *_walk(child))]
    if isinstance(value, list):
        return [item for child in value for item in _walk(child)]
    return [value] if isinstance(value, str) else []


def test_serving_igual_a_fixture_congelada() -> None:
    store = FakeObjectStore()
    result = materialize_sihd(_request(store), store)
    rendered = json.loads(store.objects[_TARGET])
    assert rendered == load_json("expected_serving.json")
    payload = result.documents[0].payload
    assert {key: rendered[key] for key in payload} == payload


def test_retorna_documento_overview_do_dataset_sihd() -> None:
    store = FakeObjectStore()
    result = materialize_sihd(_request(store), store)
    (document,) = result.documents
    (manifest,) = result.manifests
    assert document.document_name == "overview"
    assert document.schema_version == "sihd-serving-v1"
    assert document.payload["dataset"] == "sihd"
    assert manifest.object_key == _TARGET
    assert manifest.object_sha256 == cast("ObjectStat", store.stat(_TARGET)).sha256


def test_serving_nao_contem_pii_nem_identificador_de_linha() -> None:
    store = FakeObjectStore()
    materialize_sihd(_request(store), store)
    strings = _walk(json.loads(store.objects[_TARGET]))
    denied = {name.lower() for name in PII_DENY_LIST}
    assert not [item for item in strings if item.lower() in denied]
    raw_values = {
        str(value)
        for subtype in ("SIHD_INTERNACAO", "SIHD_PROC_AIH")
        for row in raw_rows(subtype)
        for name, value in row.items()
        if name in PII_DENY_LIST or name.endswith("NUM_AIH")
    }
    assert not [item for item in strings if item in raw_values]


def test_guarda_de_pii_rejeita_chave_proibida_aninhada() -> None:
    with pytest.raises(ValueError, match="pii_field_in_serving"):
        assert_no_pii({"por_cnes": [{"cnes": "1", "Paciente_Nome": "x"}]})


def test_materializa_bytes_identicos_para_mesma_entrada() -> None:
    first = FakeObjectStore()
    second = FakeObjectStore()
    materialize_sihd(_request(first), first)
    materialize_sihd(_request(second), second)
    assert first.objects[_TARGET] == second.objects[_TARGET]


def test_rejeita_target_key_fora_do_layout() -> None:
    store = FakeObjectStore()
    request = _request(store, f"serving/{TENANT}/{RUN_ID}/outro.json")
    with pytest.raises(ValueError, match="unexpected_target_key"):
        materialize_sihd(request, store)


def test_rejeita_mais_de_um_target_key() -> None:
    store = FakeObjectStore()
    request = _request(store).model_copy(
        update={"target_keys": (_TARGET, f"serving/{TENANT}/{RUN_ID}/outro.json")}
    )
    with pytest.raises(ValueError, match="target_keys_must_be_single"):
        materialize_sihd(request, store)


def test_competencia_sem_movimento_materializa_overview_zerado() -> None:
    store = FakeObjectStore()
    manifests = tuple(
        manifest
        for subtype in ("SIHD_INTERNACAO", "SIHD_PROC_AIH")
        for manifest in normalize_sihd(
            normalize_request((put_raw(store, raw_spec(subtype), pl.DataFrame()),), subtype),
            store,
        ).manifests
    )
    reconciled = reconcile_sihd(reconcile_request(manifests), store)
    request = _request(FakeObjectStore()).model_copy(
        update={
            "reconciliation_manifest": reconciled.reconciliation_manifest,
            "divergence_manifest": reconciled.divergence_manifest,
        }
    )
    result = materialize_sihd(request, store)
    assert [item.row_count for item in manifests] == [0, 0, 0, 0]
    assert reconciled.kpis["valor_total_centavos"] == 0
    assert result.documents[0].payload["totais"] == {
        "aih_com_procedimento": 0,
        "procedimento_qtd": 0,
        "valor_total_centavos": 0,
        "internacao_sem_procedimento": 0,
        "linhas_qualidade": 0,
    }
    assert result.documents[0].payload["periodo"] == {
        "dt_internacao_min": None,
        "dt_saida_max": None,
    }


_SERVING_SNAPSHOT = snapshot(
    {
        "schema_version": "sihd-serving-v1",
        "tenant_id": "354130",
        "run_id": "run-1",
        "generated_at": "2026-01-15T12:00:00Z",
        "dataset": "sihd",
        "competencia": "2026-01",
        "totais": {
            "aih_com_procedimento": 4,
            "procedimento_qtd": 10,
            "valor_total_centavos": 76303,
            "internacao_sem_procedimento": 1,
            "linhas_qualidade": 4,
        },
        "periodo": {"dt_internacao_min": "2026-01-03", "dt_saida_max": "2026-01-20"},
        "por_cnes": [
            {"cnes": "0765432", "aih_count": 1, "procedimento_qtd": 1, "valor_centavos": 1000},
            {"cnes": "1234567", "aih_count": 3, "procedimento_qtd": 9, "valor_centavos": 75303},
        ],
        "por_procedimento": [
            {
                "procedimento": "0303010037",
                "aih_count": 2,
                "procedimento_qtd": 2,
                "valor_centavos": 16025,
            },
            {
                "procedimento": "0303140151",
                "aih_count": 1,
                "procedimento_qtd": 3,
                "valor_centavos": 10000,
            },
            {
                "procedimento": "04110100",
                "aih_count": 1,
                "procedimento_qtd": 1,
                "valor_centavos": 2010,
            },
            {
                "procedimento": "0411010034",
                "aih_count": 1,
                "procedimento_qtd": 1,
                "valor_centavos": 48000,
            },
            {
                "procedimento": "0802010083",
                "aih_count": 1,
                "procedimento_qtd": 3,
                "valor_centavos": 268,
            },
        ],
        "divergencias": {
            "cnes_divergente": 2,
            "internacao_sem_proc": 1,
            "proc_sem_internacao": 1,
            "quality:campo_obrigatorio_ausente": 1,
            "quality:codigo_desconhecido": 2,
            "quality:data_invalida": 1,
        },
        "missing_sources": [],
    }
)


def test_documento_serving_confere_com_o_snapshot_inline() -> None:
    store = FakeObjectStore()

    materialize_sihd(_request(store), store)

    assert json.loads(store.objects[_TARGET]) == _SERVING_SNAPSHOT
