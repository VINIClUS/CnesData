"""Produção SUS: canônico, sobreposição possível, AIH distinta, lacunas e comparação."""

from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any, cast

import polars as pl
import pytest

from apps.central_api.tests.production_support import (
    BPA,
    CENTRO,
    CIRURGIA,
    CNES,
    COMPETENCIA,
    CONSULTA,
    HOSPITAL,
    LAB,
    SIA,
    SIHD,
    UBS,
    bpa,
    sia,
    sihd,
)
from central_api.services.procedure_groups import PROCEDURE_GROUPS
from central_api.services.production import (
    _FILES,
    Production,
    competence_series,
    load_production,
    production_keys,
)
from data_processor.sources.bpa.reconcile import _RECONCILIATION_SCHEMA as BPA_SCHEMA
from data_processor.sources.cnes.reconcile import _GOLD_SCHEMA
from data_processor.sources.sia.reconcile import _RECONCILIATION_COLUMNS
from data_processor.sources.sihd.reconcile import _RECONCILIATION_SCHEMA as SIHD_SCHEMA

AGOSTO = "2026-08"
ALL = {"sia": SIA, "bpa": BPA, "sihd": SIHD, "cnes": CNES}


class _Run:
    run_id = "run-1"


class _Publication:
    run = _Run()
    published_at = datetime(2026, 11, 8, tzinfo=UTC)


def _production(
    current: dict[str, pl.DataFrame], earlier: dict[tuple[str, str], pl.DataFrame] | None = None
) -> Production:
    frames = {(dataset, COMPETENCIA): frame for dataset, frame in current.items()}
    frames |= earlier or {}
    publications = {key: _Publication() for key in frames}
    by_publication = {id(item): frames[key] for key, item in publications.items()}

    class Reader:
        def read_parquet(self, publication: Any, _: str, columns: tuple[str, ...]) -> pl.DataFrame:
            return by_publication[id(publication)].select(columns)

    return load_production(cast("Any", Reader()), COMPETENCIA, cast("Any", publications))


def test_colunas_lidas_existem_no_que_o_processador_publica() -> None:
    published = {
        "sia": set(_RECONCILIATION_COLUMNS),
        "bpa": set(BPA_SCHEMA),
        "sihd": set(SIHD_SCHEMA),
        "cnes": set(_GOLD_SCHEMA),
    }

    assert all(set(columns) <= published[name] for name, (_, columns) in _FILES.items())


@pytest.mark.parametrize(
    ("competencia", "expected"),
    [
        ("2026-09", ("2026-04", "2026-05", "2026-06", "2026-07", "2026-08", "2026-09")),
        ("2026-02", ("2025-09", "2025-10", "2025-11", "2025-12", "2026-01", "2026-02")),
    ],
)
def test_serie_tem_seis_competencias_e_vira_o_ano(competencia: str, expected: tuple) -> None:
    assert competence_series(competencia) == expected


def test_bpa_e_cnes_so_sao_lidos_na_competencia_pedida() -> None:
    keys = production_keys(COMPETENCIA)

    assert {month for dataset, month in keys if dataset in {"bpa", "cnes"}} == {COMPETENCIA}
    assert len(keys) == 14


def test_valor_aprovado_vem_so_de_apac_e_sihd() -> None:
    value = _production(ALL).approved_value

    assert (value.sia.cents, value.sihd.cents, value.total.cents) == (50_000, 110_501, 160_501)


def test_variacao_exige_competencia_anterior_publicada_com_as_mesmas_fontes() -> None:
    august = sia((UBS, LAB, "SIA_APA", 1, 1, 40_000))
    alone = _production(ALL).approved_value
    partial = _production(ALL, {("sia", AGOSTO): august}).approved_value
    full = _production(
        ALL, {("sia", AGOSTO): august, ("sihd", AGOSTO): sihd((HOSPITAL, CIRURGIA, ["A"], 1, 10))}
    ).approved_value

    assert [item.previous_cents for item in (alone.sia, alone.sihd, alone.total)] == [None] * 3
    assert (partial.sia.previous_cents, partial.total.previous_cents) == (40_000, None)
    assert (full.sihd.previous_cents, full.total.previous_cents) == (10, 40_010)


def test_fonte_ausente_na_pedida_nao_mostra_o_valor_anterior() -> None:
    august = sia((UBS, LAB, "SIA_APA", 1, 1, 40_000))

    value = _production({"sihd": SIHD}, {("sia", AGOSTO): august}).approved_value

    assert (value.sia.cents, value.sia.previous_cents) == (None, None)


def test_serie_deixa_nula_a_lacuna_e_zero_so_a_apac_de_valor_zero() -> None:
    zero = sia((UBS, LAB, "SIA_APA", 1, 1, 0))

    series = _production(ALL, {("sia", "2026-07"): zero}).series

    assert [(item.competencia, item.sia_cents, item.sihd_cents) for item in series] == [
        ("2026-04", None, None),
        ("2026-05", None, None),
        ("2026-06", None, None),
        ("2026-07", 0, None),
        ("2026-08", None, None),
        ("2026-09", 50_000, 110_501),
    ]


def test_sia_sem_linha_apac_tem_valor_desconhecido_e_nao_zero() -> None:
    closed = sia((UBS, CONSULTA, "SIA_BPIHST", 5, 6, None))
    august = sia((UBS, LAB, "SIA_APA", 1, 1, 5_000_000))

    found = _production({"sia": closed, "sihd": SIHD}, {("sia", AGOSTO): august})

    assert found.missing_sources == ("bpa", "cnes")
    assert asdict(found.approved_value) == {
        "sia": {"cents": None, "previous_cents": None},
        "sihd": {"cents": 110_501, "previous_cents": None},
        "total": {"cents": 110_501, "previous_cents": None},
    }
    assert found.series[-1].sia_cents is None
    assert {group.ambulatory_approved_cents for group in found.groups} == {None}
    assert found.by_source[0].approved_cents is None


def test_sobreposicao_conta_a_maior_copia_por_estabelecimento_e_procedimento() -> None:
    overlap = _production(ALL).possible_overlap

    # UBS: BPI 2, BPIHST 5, BPA_I 3+4; CENTRO: BPIHST 1; sem CNES: BPA_I 1.
    assert overlap is not None
    assert asdict(overlap) == {
        "received_rows": 16,
        "estimated_canonical_rows": 9,
        "possible_overlap_rows": 7,
    }


def test_procedimentos_ou_estabelecimentos_diferentes_nao_se_sobrepoem() -> None:
    found = _production(
        {
            "sia": sia((UBS, CONSULTA, "SIA_BPI", 4, 4, None)),
            "bpa": bpa((UBS, LAB, "1", "BPA_I", 4, 4), (CENTRO, CONSULTA, "1", "BPA_I", 4, 4)),
        }
    )

    assert found.possible_overlap is not None
    assert found.possible_overlap.possible_overlap_rows == 0
    assert found.procedures.ambulatory == 12


def test_sobreposicao_e_nula_sem_uma_das_fontes() -> None:
    assert _production({"sia": SIA}).possible_overlap is None
    assert _production({"bpa": BPA}).possible_overlap is None


def test_quantidade_ambulatorial_nao_soma_copias_do_individualizado() -> None:
    procedures = _production(ALL).procedures

    # APA 10 + BPA_C 29 + UBS max(2, 6, 7) + CENTRO 1 + sem CNES 2.
    assert (procedures.ambulatory, procedures.hospital) == (49, 8)


def test_composicao_por_fonte_informa_quantidade_e_valor_so_de_quem_tem() -> None:
    volumes = _production(ALL).by_source

    assert [(v.source, v.rows, v.quantity, v.approved_cents) for v in volumes] == [
        ("SIA_APA", 3, 10, 50_000),
        ("SIA_BPI", 2, 2, None),
        ("SIA_BPIHST", 6, 7, None),
        ("BPA_C", 3, 29, None),
        ("BPA_I", 8, 9, None),
        ("SIHD", None, 8, 110_501),
    ]


def test_grupos_usam_o_nome_oficial_e_fecham_com_os_totais() -> None:
    found = _production(ALL)
    rows = [
        (
            group.code,
            group.name,
            group.ambulatory_quantity,
            group.ambulatory_approved_cents,
            group.hospital_quantity,
            group.hospital_approved_cents,
        )
        for group in found.groups
    ]

    assert rows == [
        ("02", "Procedimentos com finalidade diagnóstica", 10, 50_000, 0, 0),
        ("03", "Procedimentos clínicos", 30, None, 6, 10_500),
        ("04", "Procedimentos cirúrgicos", 0, None, 2, 100_001),
        (None, None, 9, None, 0, 0),
    ]
    assert sum(row[2] or 0 for row in rows) == found.procedures.ambulatory
    assert sum(row[5] or 0 for row in rows) == found.approved_value.sihd.cents


@pytest.mark.parametrize(
    "code", ["1001010010", "0010100100", "030101007", "03010100720", "03A1010072"]
)
def test_codigo_fora_da_tabela_oficial_fica_sem_grupo(code: str) -> None:
    (group,) = _production({"sia": sia((UBS, code, "SIA_APA", 1, 2, 30))}).groups

    assert (group.code, group.name, group.ambulatory_quantity) == (None, None, 2)


def test_tabela_de_grupos_vai_do_01_ao_09() -> None:
    assert list(PROCEDURE_GROUPS) == [f"0{digit}" for digit in range(1, 10)]


def test_internacoes_contam_aih_distinta_no_total_e_por_hospital() -> None:
    admissions = _production(ALL).admissions

    assert SIHD["aih_count"].sum() == 5
    assert admissions is not None
    assert asdict(admissions) == {
        "total": 3,
        "approved_cents": 110_501,
        "approved_cents_per_admission": 36_834,
        "by_hospital": (
            {
                "cnes": HOSPITAL,
                "admissions": 3,
                "approved_cents": 110_001,
                "approved_cents_per_admission": 36_667,
            },
            {
                "cnes": CENTRO,
                "admissions": 1,
                "approved_cents": 500,
                "approved_cents_per_admission": 500,
            },
        ),
    }


def test_internacao_sem_cnes_fica_em_linha_propria_e_sihd_vazio_nao_divide_por_zero() -> None:
    nameless = _production({"sihd": sihd((None, CIRURGIA, ["A"], 1, 101))}).admissions
    empty = _production({"sihd": sihd()}).admissions

    assert nameless is not None
    assert empty is not None
    assert [(item.cnes, item.admissions) for item in nameless.by_hospital] == [(None, 1)]
    assert (empty.total, empty.approved_cents_per_admission, empty.by_hospital) == (0, None, ())


def test_cobertura_separa_quem_produziu_fora_do_cnes_publicado() -> None:
    coverage = _production(ALL).coverage

    # Produziram UBS, CENTRO e HOSPITAL; o HOSPITAL não está no CNES publicado.
    assert asdict(coverage) == {
        "with_production": 3,
        "with_production_in_network": 2,
        "network_total": 3,
    }


def test_cobertura_sem_cnes_mantem_quem_produziu_e_deixa_o_total_nulo() -> None:
    coverage = _production({"bpa": BPA}).coverage

    assert (coverage.with_production, coverage.network_total) == (2, None)
    assert coverage.with_production_in_network is None


def test_sem_publicacao_tudo_fica_nulo_e_nada_vira_zero() -> None:
    found = _production({})

    assert found.missing_sources == ("sia", "bpa", "sihd", "cnes")
    assert found.approved_value.total.cents is None
    assert (found.procedures.ambulatory, found.procedures.hospital) == (None, None)
    assert found.coverage.with_production is None
    assert (found.admissions, found.groups, found.by_source) == (None, (), ())


@pytest.mark.parametrize("missing", ["sia", "bpa", "sihd", "cnes"])
def test_fonte_ausente_nao_altera_as_outras(missing: str) -> None:
    full = _production(ALL)
    found = _production({name: frame for name, frame in ALL.items() if name != missing})

    assert found.missing_sources == (missing,)
    kept = {item.source: item for item in found.by_source}
    assert kept == {
        item.source: item for item in full.by_source if not item.source.lower().startswith(missing)
    }
    assert (found.admissions is None) == (missing == "sihd")
    nulls = {
        name
        for name in asdict(found.groups[0])
        if all(getattr(group, name) is None for group in found.groups)
    }
    assert nulls == {
        "sia": {"ambulatory_approved_cents"},
        "sihd": {"hospital_quantity", "hospital_approved_cents"},
    }.get(missing, set())
