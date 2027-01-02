"""Classificação dos vínculos sobre a saída real de reconcile_cnes."""

from dataclasses import replace
from io import BytesIO
from typing import Any
from unittest.mock import Mock

import polars as pl
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from apps.central_api.tests.assignment_support import cns, cpf, reconcile, row
from central_api.services.assignment_table import DifferenceField, Situation, SourceIds, classify
from central_api.services.assignments import (
    ComparisonUnavailable,
    SearchFilters,
    assignment_id,
    load_assignments,
    table_bytes,
)
from central_api.services.occupation_groups import (
    HoursBand,
    OccupationGroup,
    fold_name,
    fold_term,
    hours_band,
    occupation_group,
)
from central_api.services.published_reader import ImmutableCache
from cnes_contracts.manifests.raw import SourceType

NURSE = "223505"
ALL = SearchFilters()


def _zero(**counts: int) -> dict[str, int]:
    return dict.fromkeys(Situation, 0) | counts


def _search(found: Any, **filters: Any) -> Any:
    return found.search(SearchFilters(**filters), 0, 100)


def _names(found: Any, term: str) -> list[str]:
    return [item["name"] for item in _search(found, term=term).rows]


def test_cbo_divergente_unico_vira_um_so_vinculo_diferente() -> None:
    found = reconcile([row(1)], [row(1, CBO=NURSE, CH_TOTAL=30)]).assignments()

    [item] = found.search(ALL, 0, 10).rows

    assert found.situations() == _zero(different=1)
    assert (item["occupation_local"], item["occupation_national"]) == ("225125", NURSE)
    assert (item["hours_total_local"], item["hours_total_national"]) == (40, 30)
    counts = found.counts()
    assert (counts.local_assignments, counts.national_assignments) == (1, 1)
    assert found.fields() == {"weekly_hours": 1, "occupation": 1, "bond_type": 0, "other": 0}


def test_par_ambiguo_continua_exclusivo() -> None:
    two_national = [row(1, CBO=NURSE), row(1, CBO="223208")]
    found = reconcile([row(1), row(2)], [*two_national, row(2)]).assignments()

    assert found.situations() == _zero(match=1, local_only=1, national_only=2)


def test_cbo_diferente_em_outro_cnes_nao_e_pareado() -> None:
    found = reconcile([row(1)], [row(1, CBO=NURSE, CNES="0000002")]).assignments()

    assert found.situations() == _zero(local_only=1, national_only=1)


def test_par_convive_com_vinculo_igual_da_mesma_pessoa() -> None:
    same = row(1, CBO="223208")
    found = reconcile([row(1), same], [row(1, CBO=NURSE), same]).assignments()

    assert found.situations() == _zero(match=1, different=1)


def test_pessoa_sem_cns_e_pareada_pelo_cpf() -> None:
    missing = {"CNS": None}
    local, other = row(1, **missing), row(1, CBO=NURSE, **missing)

    assert reconcile([local], [other]).assignments().situations() == _zero(different=1)


def test_cns_vazio_usa_a_mesma_identidade_do_processor() -> None:
    local, other = row(1, CNS=""), row(1, CNS="", CH_TOTAL=30)
    reconciled = reconcile([local, row(2, CNS="")], [other])

    found = reconciled.assignments()

    assert found.situations() == _zero(different=1, local_only=1)
    assert found.counts().professionals == 2


def test_diferenca_so_na_composicao_da_carga_horaria_e_contada_uma_vez() -> None:
    national = row(1, CH_AMBULATORIAL=20, CH_HOSPITALAR=20)
    found = reconcile([row(1)], [national]).assignments()

    assert found.fields() == {"weekly_hours": 1, "occupation": 0, "bond_type": 0, "other": 0}


def test_valor_em_uma_so_fonte_nao_e_diferenca() -> None:
    found = reconcile([row(1, TIPO_VINCULO=None)], [row(1)]).assignments()

    assert found.situations() == _zero(match=1)


def test_carga_horaria_ausente_no_local_nao_usa_a_do_par_nacional() -> None:
    found = reconcile([row(1, CH_TOTAL=None)], [row(1, CBO=NURSE, CH_TOTAL=10)]).assignments()

    assert _search(found, hours_band=HoursBand.NOT_INFORMED).total == 1
    assert found.hours()[HoursBand.NOT_INFORMED] == 1


def test_sem_nacional_nada_e_declarado_so_local() -> None:
    found = reconcile([row(1), row(2)], None).assignments()

    assert found.situations() is None
    assert found.fields() is None
    assert found.counts().national_assignments is None
    assert found.establishments()[0].situations is None
    assert [item["situation"] for item in found.search(ALL, 0, 10).rows] == [None, None]
    for filters in ({"situation": Situation.LOCAL_ONLY}, {"field": DifferenceField.OCCUPATION}):
        with pytest.raises(ComparisonUnavailable):
            _search(found, **filters)


def test_publicacao_sem_linhas_tem_zero_e_nao_nulo() -> None:
    found = reconcile([], []).assignments()

    assert found.situations() == _zero()
    assert (found.counts().professionals, found.counts().establishments) == (0, 0)
    assert set(found.hours().values()) == set(found.occupations().values()) == {0}


def test_linha_de_manifesto_desconhecido_e_recusada() -> None:
    frames = reconcile([row(1)], None).frames

    with pytest.raises(ValueError, match="source_manifest_unknown"):
        classify(
            frames["cnes.parquet"], frames["cnes_divergences.parquet"], SourceIds("outro", None)
        )


def test_tabela_guardada_nao_tem_cpf() -> None:
    found = reconcile([row(1)], [row(1, CPF=cpf(2))]).assignments()

    assert found.situations() == _zero(different=1)
    assert cpf(1) not in found.table.write_json()
    assert cpf(2) not in found.table.write_json()


def test_nome_do_estabelecimento_e_o_primeiro_informado_no_cnes() -> None:
    rows = [row(1), row(2, ESTABELECIMENTO="UBS Vila Esperança"), row(3, CNES="0000009")]
    found = reconcile(rows, None).assignments()

    assert [(item.cnes, item.name) for item in found.establishments()] == [
        ("0000009", None),
        ("2054312", "UBS Vila Esperança"),
    ]


def test_vinculo_sem_cnes_conta_no_total_e_nao_e_pareado_nem_herda_nome() -> None:
    blank = {"CNES": None}
    local = [row(1, **blank, ESTABELECIMENTO="UBS A"), row(2, **blank), row(3)]
    found = reconcile(local, [row(1, CBO=NURSE, **blank), row(2, CH_TOTAL=30, **blank)])

    assignments = found.assignments()

    assert assignments.situations() == _zero(different=1, local_only=2, national_only=1)
    assert assignments.counts().establishments == 1
    assert [(item.cnes, item.name) for item in assignments.establishments()] == [
        ("2054312", None),
        (None, None),
    ]
    assert _search(assignments, term="pessoa 00002").rows[0]["establishment"] is None


def test_cbo_ausente_compara_os_outros_campos_mas_nao_forma_par() -> None:
    local = [row(1, CBO=None), row(2, CBO=None)]
    national = [row(1, CBO=None, CH_TOTAL=30), row(2)]

    found = reconcile(local, national).assignments()

    assert found.situations() == _zero(different=1, local_only=1, national_only=1)


@pytest.mark.parametrize("field", ["CBO", "CNES"])
def test_codigo_em_branco_nao_forma_par(field: str) -> None:
    other = {"CBO": NURSE, "CNES": ""} if field == "CNES" else {"CBO": NURSE}
    found = reconcile([row(1, **{field: ""})], [row(1, **other)]).assignments()

    assert found.situations() == _zero(local_only=1, national_only=1)


def test_pessoas_sem_documento_nao_sao_pareadas() -> None:
    blank = {"CNS": "", "CPF": ""}
    found = reconcile([row(1, **blank)], [row(2, CBO=NURSE, **blank)]).assignments()

    assert found.situations() == _zero(local_only=1, national_only=1)


def test_cache_separa_os_vinculos_por_tenant_e_run() -> None:
    cache = ImmutableCache()
    loaded = []
    for tenant, run_id, people in (("354130", "a", 1), ("354130", "b", 2), ("355030", "a", 3)):
        reconciled = reconcile([row(person) for person in range(people)], None, run_id)
        publication = reconciled.assignments().publication
        publication = replace(
            publication, run=publication.run.model_copy(update={"tenant_id": tenant})
        )
        reader: Any = Mock()
        reader.read_parquet.side_effect = lambda _, name, *__, kept=reconciled: kept.frames[name]
        reader.manifest.return_value.outputs = [
            Mock(
                layer="normalized",
                source_type=SourceType.CNES_LOCAL,
                manifest_id=f"{run_id}-cnes_local.parquet",
            )
        ]
        loaded.append(load_assignments(reader, cache, publication).table.height)

    assert loaded == [1, 2, 3]


def test_limite_do_cache_conta_pelo_menos_o_tamanho_serializado_da_tabela() -> None:
    table = reconcile([row(person) for person in range(500)], None).assignments().table
    buffer = BytesIO()
    table.write_ipc(buffer)

    assert table_bytes(table) >= buffer.tell() * 0.9


def test_busca_ignora_acento_caixa_e_espaco_repetido() -> None:
    rows = [row(1, NOME_PROFISSIONAL="JOÃO  DA CONCEIÇÃO"), row(2, NOME_PROFISSIONAL="ANA")]
    found = reconcile(rows, None).assignments()

    assert _names(found, "joao da conceicao") == ["JOÃO  DA CONCEIÇÃO"]
    assert _names(found, " CONCEIÇÃO ") == ["JOÃO  DA CONCEIÇÃO"]
    assert _names(found, ".*") == []
    assert _names(found, "-") == []
    assert len(_names(found, "  ")) == 2


def test_busca_por_codigo_encontra_os_dois_cbos_do_par_e_o_cnes() -> None:
    found = reconcile([row(1), row(2)], [row(1, CBO=NURSE), row(2)]).assignments()

    assert _names(found, NURSE) == ["PESSOA 00001"]
    assert len(_names(found, "2251")) == 2
    assert len(_names(found, "2054312")) == 2


@pytest.mark.parametrize("term", [cns(1)[:14], cns(1)[-4:], cns(1)[:6], cpf(1), cpf(1)[:9]])
def test_documento_parcial_ou_cpf_nao_encontra_ninguem(term: str) -> None:
    found = reconcile([row(1, NOME_PROFISSIONAL="ANA")], None).assignments()

    assert _names(found, term) == []


def test_cns_completo_encontra_com_ou_sem_espacos() -> None:
    found = reconcile([row(1), row(2)], None).assignments()
    spaced = f"{cns(1)[:3]} {cns(1)[3:7]} {cns(1)[7:11]} {cns(1)[11:]}"

    assert _names(found, cns(1)) == _names(found, spaced) == ["PESSOA 00001"]


def test_nome_social_prevalece_e_nome_social_em_branco_e_ignorado() -> None:
    rows = [row(1, NOME_PROFISSIONAL="REGISTRO", NOME_SOCIAL="ÁGATA"), row(2, NOME_SOCIAL="  ")]
    found = reconcile(rows, None).assignments()

    assert _names(found, "registro") == _names(found, "agata") == ["ÁGATA"]
    assert _names(found, "pessoa") == ["PESSOA 00002"]


def test_nome_social_vale_para_todas_as_linhas_da_pessoa() -> None:
    civil = {"NOME_PROFISSIONAL": "REGISTRO CIVIL"}
    local = [row(1, **civil, NOME_SOCIAL="ÁGATA"), row(2, CNS=None, **civil, NOME_SOCIAL="BIA")]
    national = [
        row(1, **civil),
        row(1, **civil, CNES="0000002"),
        row(1, **civil, CNES="0000003", CBO=NURSE),
        row(2, **civil, CNES="0000002"),
    ]
    found = reconcile(local, national).assignments()

    rows = found.search(ALL, 0, 100).rows

    assert sorted(item["name"] for item in rows) == ["BIA", "BIA", "ÁGATA", "ÁGATA", "ÁGATA"]
    assert all(item["has_social_name"] for item in rows)
    assert len(_names(found, "agata")) == 3


def test_nome_social_atravessa_registros_ligados_so_por_um_terceiro() -> None:
    rows = [
        row(1, CNS=None, NOME_SOCIAL="ÁGATA"),
        row(1, CNES="0000002"),
        row(1, CPF=None, CNES="0000003"),
    ]

    found = reconcile(rows, None).assignments()

    assert {item["name"] for item in found.search(ALL, 0, 9).rows} == {"ÁGATA"}


def test_documento_de_preenchimento_nao_une_pessoas() -> None:
    filler = {"CPF": "0" * 11}
    rows = [row(1, **filler, NOME_SOCIAL="ÁGATA"), row(2, **filler)]

    assert _names(reconcile(rows, None).assignments(), "pessoa") == ["PESSOA 00002"]


def test_nome_social_nao_passa_para_outra_pessoa_sem_documento() -> None:
    blank = {"CNS": None, "CPF": ""}
    rows = [row(1, **blank, NOME_SOCIAL="ÁGATA"), row(2, **blank, CNES="0000002")]

    assert _names(reconcile(rows, None).assignments(), "pessoa") == ["PESSOA 00002"]


def test_nome_de_registro_oculto_so_casa_por_inteiro() -> None:
    names = {"NOME_PROFISSIONAL": " JOSÉ  DA SILVA ", "NOME_SOCIAL": "ÁGATA DA SILVA"}
    national = row(1, NOME_PROFISSIONAL="JOSE SILVA", CNES="2054312")
    found = reconcile([row(1, **names)], [national]).assignments()
    full = "jose da silva"

    assert _names(found, full) == _names(found, "José da Silva") == ["ÁGATA DA SILVA"]
    assert _names(found, "jose silva") == ["ÁGATA DA SILVA"]
    partial = {full[:end] for end in range(1, len(full))} | {
        full[start:] for start in range(1, len(full))
    }
    visible = {term for term in partial if fold_term(term) in "agata da silva"}
    assert [term for term in partial - visible if _names(found, term)] == []
    assert _names(found, "gata da") == ["ÁGATA DA SILVA"]


def test_ordem_e_estavel_e_as_paginas_cobrem_tudo_sem_repetir() -> None:
    rows = [row(person, NOME_PROFISSIONAL="MESMO NOME") for person in range(7)]
    found = reconcile(rows, None).assignments()

    pages = [found.search(ALL, offset, 3).rows for offset in (0, 3, 6, 9)]
    positions = [item["position"] for page in pages for item in page]

    assert [len(page) for page in pages] == [3, 3, 1, 0]
    assert positions == list(range(7))


def test_id_so_abre_vinculo_da_mesma_publicacao() -> None:
    found = reconcile([row(1)], None).assignments()
    valid = assignment_id("run-1", 0)

    opened = found.find(valid)

    assert opened is not None
    assert opened["name"] == "PESSOA 00001"
    for other in (
        assignment_id("run-2", 0),
        assignment_id("run-1", 9),
        assignment_id("run-1", -1),
        assignment_id("run-1", 10**40),
        f"{valid}!",
        "",
        "ção",
    ):
        assert found.find(other) is None


@pytest.mark.parametrize(
    ("code", "group"),
    [
        ("322205", "nursing_technicians"),
        ("322210", "nursing_technicians"),
        ("322255", "health_agents"),
        ("322260", "health_agents"),
        ("515105", "health_agents"),
        ("515140", "health_agents"),
        ("5151f1", "health_agents"),
        ("515135", "other"),
        ("223505", "nurses"),
        ("2235C3", "nurses"),
        ("225125", "physicians"),
        ("2231F9", "physicians"),
        ("223305", "other"),
        ("223208", "dentistry"),
        ("322415", "dentistry"),
        ("516220", "other"),
        (None, "other"),
    ],
)
def test_cbo_cai_no_grupo_da_cbo_2002(code: str | None, group: str) -> None:
    frame = pl.DataFrame({"cbo": [code]}, schema={"cbo": pl.String})

    assert frame.select(occupation_group(pl.col("cbo"))).item() == group


@pytest.mark.parametrize(
    ("hours", "band"),
    [
        (0, "under_20"),
        (19, "under_20"),
        (20, "from_20"),
        (24, "from_20"),
        (29, "from_20"),
        (30, "from_30"),
        (36, "from_30"),
        (39, "from_30"),
        (40, "exactly_40"),
        (41, "over_40"),
        (168, "over_40"),
        (None, "not_informed"),
    ],
)
def test_carga_horaria_intermediaria_fica_na_faixa_que_comeca_antes(hours, band: str) -> None:
    frame = pl.DataFrame({"h": [hours]}, schema={"h": pl.Int64})

    assert frame.select(hours_band(pl.col("h"))).item() == band


@given(st.text(max_size=30).filter(lambda text: "\n" not in text))
def test_termo_e_nome_tem_a_mesma_forma_dobrada(text: str) -> None:
    folded = pl.DataFrame({"n": [text]}).select(fold_name(pl.col("n"))).item()

    assert " ".join(folded.split()) == fold_term(text)


_rows = st.lists(
    st.builds(
        row,
        person=st.integers(1, 4),
        CBO=st.sampled_from(["225125", NURSE, "322255", None]),
        CNES=st.sampled_from(["0000001", "0000002", None]),
        CH_TOTAL=st.sampled_from([None, 10, 24, 36, 40, 44]),
        TIPO_VINCULO=st.sampled_from([None, "010101", "010500"]),
        NOME_SOCIAL=st.sampled_from([None, "SOCIAL"]),
    ),
    max_size=8,
)


@settings(deadline=None)
@given(local=_rows, national=_rows)
def test_situacoes_somam_o_total_e_os_filtros_particionam(local, national) -> None:
    found = reconcile(local, national).assignments()
    total, situations = found.table.height, found.situations()

    def part(name: str, values: Any) -> int:
        return sum(_search(found, **{name: value}).total for value in values)

    assert situations is not None
    assert sum(situations.values()) == total
    assert part("situation", Situation) == total
    assert part("occupation", OccupationGroup) == total
    assert part("hours_band", HoursBand) == total
    without_cnes = found.table["cnes"].null_count()
    assert part("cnes", ("0000001", "0000002")) + without_cnes == total
    assert sum(item.local_assignments for item in found.establishments()) == (
        found.counts().local_assignments
    )
    for group, count in found.occupations().items():
        kept = _search(found, occupation=group).situations
        assert count == sum(kept.values()) - kept[Situation.NATIONAL_ONLY]
    for band, count in found.hours().items():
        kept = _search(found, hours_band=band).situations
        assert count == sum(kept.values()) - kept[Situation.NATIONAL_ONLY]
    for field, count in (found.fields() or {}).items():
        assert _search(found, field=field).total == count


@settings(deadline=None)
@given(local=_rows, national=_rows)
def test_totais_batem_com_o_serving_descontados_os_pares(local, national) -> None:
    # The serving cannot be materialized without a match, so one is always present.
    anchor = row(9)
    reconciled = reconcile([*local, anchor], [*national, anchor])
    kpis = reconciled.serving()["kpis"]
    found = reconciled.assignments()
    situations, counts = found.situations(), found.counts()

    assert situations is not None
    pairs = kpis["reconciled_row_count"] - found.table.height
    assert pairs >= 0
    assert situations == {
        "match": kpis["match_count"] - kpis["conflict_count"],
        "different": kpis["conflict_count"] + pairs,
        "local_only": kpis["local_only_count"] - pairs,
        "national_only": kpis["national_only_count"] - pairs,
    }
    assert counts.professionals == kpis["active_professional_count"]
    assert counts.local_assignments == kpis["match_count"] + kpis["local_only_count"]
    assert counts.national_assignments == kpis["match_count"] + kpis["national_only_count"]
