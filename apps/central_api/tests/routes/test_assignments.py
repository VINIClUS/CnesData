"""E2E em moto: do parquet publicado até o HTTP do panorama, da busca e do detalhe."""

import logging
from collections import Counter
from collections.abc import Iterator
from datetime import timedelta
from typing import Any
from unittest.mock import patch

import pytest

from apps.central_api.tests.assignment_support import (
    cns,
    cpf,
    normalize_unit,
    reconcile,
    row,
)
from apps.central_api.tests.dashboard_support import NATIONAL, NOW, Published, Received, Stack
from apps.central_api.tests.iam_route_trace import SUBJECT, TENANT, TOKEN, recorded_api
from apps.central_api.tests.routes.test_dashboard_reads import BASE, MEMBERSHIP, OTHER, Api
from central_api.http import ConcurrencyGate
from central_api.routes.assignments import mask_cns
from central_api.services import assignments
from cnes_contracts.manifests.raw import SourceType
from cnes_domain.control_plane.enums import RunState

NURSE = "223505"
PERIOD = {"competencia": "2026-09"}
OVERVIEW = "/overview?competencia=2026-09"
WORKFORCE = "/workforce?competencia=2026-09"
SEARCH = "/assignments/search"
LOCAL = (
    row(1, NOME_PROFISSIONAL="ANA RIBEIRO", ESTABELECIMENTO="UBS VILA ESPERANÇA"),
    row(2, NOME_PROFISSIONAL="CARLOS MOURA", CH_TOTAL=24),
    row(3, NOME_PROFISSIONAL="REGISTRO CIVIL", NOME_SOCIAL="BEATRIZ LIMA", CNES="0000009"),
    row(4, NOME_PROFISSIONAL="DANIELA SOUZA", CBO="322205", CH_TOTAL=44),
)
NATIONAL_ROWS = (
    row(1, NOME_PROFISSIONAL="ANA RIBEIRO", CH_TOTAL=30),
    row(2, NOME_PROFISSIONAL="CARLOS MOURA", CBO=NURSE, CH_TOTAL=24),
    row(3, NOME_PROFISSIONAL="OUTRO REGISTRO", CNES="0000009", CPF=cpf(33), SEXO="M"),
    row(5, NOME_PROFISSIONAL="EDUARDO COSTA"),
)


class AssignmentsApi(Api):
    def post(self, body: dict[str, Any], tenant: str = TENANT) -> Any:
        headers = {"Authorization": f"Bearer {TOKEN}", "X-Tenant-Id": tenant}
        return self.client.post(f"{BASE}{SEARCH}", headers=headers, json=PERIOD | body)

    def search(self, **body: Any) -> Any:
        response = self.post(body)
        assert response.status_code == 200, response.text
        assert response.headers["cache-control"] == "private, no-store"
        return response.json()

    def detail(self, name: str) -> Any:
        [item] = self.search(q=name)["items"]
        return self.json(f"/assignments/{item['id']}?competencia=2026-09")


@pytest.fixture
def api(session_root_ca) -> Iterator[AssignmentsApi]:
    stack = Stack()
    with recorded_api(session_root_ca, stack.create) as (client, recorder):
        yield AssignmentsApi(client, recorder, stack)


@pytest.fixture
def published(api: AssignmentsApi) -> AssignmentsApi:
    api.stack.publish(reconcile(LOCAL, NATIONAL_ROWS).published())
    return api


def _fields(detail: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {item["attribute"]: item for item in detail["fields"]}


def test_panorama_resume_a_publicacao_com_o_par_de_cbo_contado_uma_vez(published) -> None:
    body = published.json(OVERVIEW)

    establishments = body.pop("by_establishment")
    assert body == {
        "competencia": "2026-09",
        "run_id": "run-1",
        "published_at": "2026-11-08T11:42:00Z",
        "missing_sources": [],
        "professionals": 5,
        "establishments": 2,
        "local_assignments": 4,
        "national_assignments": 4,
        "situations": {"match": 0, "different": 3, "local_only": 1, "national_only": 1},
        "fields": {"weekly_hours": 1, "occupation": 1, "bond_type": 0, "other": 1},
        "received_at": {"local": None, "national": None},
    }
    assert [(item["cnes"], item["name"]) for item in establishments] == [
        ("0000009", None),
        ("2054312", "UBS VILA ESPERANÇA"),
    ]
    assert establishments[1]["situations"] == {
        "match": 0,
        "different": 2,
        "local_only": 1,
        "national_only": 1,
    }


def test_forca_de_trabalho_soma_os_vinculos_locais(published) -> None:
    body = published.json(WORKFORCE)

    groups = {item["group"]: item["assignments"] for item in body["occupations"]}
    hours = [(item["min_hours"], item["max_hours"], item["assignments"]) for item in body["hours"]]
    assert groups == {
        "nursing_technicians": 1,
        "nurses": 0,
        "health_agents": 0,
        "physicians": 3,
        "dentistry": 0,
        "other": 0,
    }
    assert hours == [
        (None, 19, 0),
        (20, 29, 1),
        (30, 39, 0),
        (40, 40, 2),
        (41, None, 1),
        (None, None, 0),
    ]
    assert (body["professionals"], body["local_assignments"]) == (5, 4)


def test_totais_batem_entre_panorama_busca_e_detalhe(published) -> None:
    overview, everything = published.json(OVERVIEW), published.search()

    assert everything["counts"] == overview["situations"]
    assert everything["total"] == sum(overview["situations"].values()) == 5
    for status, total in overview["situations"].items():
        page = published.search(status=status)
        assert (page["total"], page["counts"]) == (total, overview["situations"])
        for item in page["items"]:
            detail = published.json(f"/assignments/{item['id']}?competencia=2026-09")
            assert detail["status"] == item["status"] == status
    for field, total in overview["fields"].items():
        assert published.search(field=field)["total"] == total
    for item in overview["by_establishment"]:
        assert published.search(cnes=item["cnes"])["counts"] == item["situations"]


def test_busca_pagina_em_ordem_estavel_e_mascara_o_cns(published) -> None:
    first = published.search(page_size=2)
    last = published.search(page_size=2, page=3)

    assert [item["name"] for item in first["items"]] == ["ANA RIBEIRO", "BEATRIZ LIMA"]
    assert [item["name"] for item in last["items"]] == ["EDUARDO COSTA"]
    assert published.search(page=9)["items"] == []
    ana = first["items"][0]
    assert ana["cns"] == "•••• 0001"
    assert (ana["hours_local"], ana["hours_national"]) == (40, 30)
    assert [(item["attribute"], item["difference"]) for item in ana["differences"]] == [
        ("hours_total", 10)
    ]


def test_detalhe_compara_os_valores_e_mostra_quando_cada_fonte_chegou(published) -> None:
    full = published.stack.receive(Received("snap-1"))
    delta = published.stack.receive(
        Received("snap-0", base=full, created_at=NOW + timedelta(hours=1))
    )
    national = published.stack.receive(
        Received("snap-3", SourceType.CNES_NACIONAL, created_at=NOW + timedelta(hours=2))
    )
    published.stack.receive(Received("snap-4", created_at=NOW + timedelta(days=9)))
    normalize_unit(published.stack, "run-1", (delta, full))
    normalize_unit(published.stack, "run-1", (national,))

    detail = published.detail("ana ribeiro")

    assert published.json(OVERVIEW)["received_at"] == detail["received_at"]
    assert detail["received_at"] == {
        "local": "2026-11-08T12:42:00Z",
        "national": "2026-11-08T13:42:00Z",
    }
    assert _fields(detail)["hours_total"] == {
        "attribute": "hours_total",
        "field": "weekly_hours",
        "local": "40",
        "national": "30",
        "differs": True,
        "difference": 10,
        "withheld": False,
    }
    assert _fields(detail)["occupation"]["differs"] is False


def test_detalhe_de_um_lado_so_nao_inventa_o_outro(published) -> None:
    detail = published.detail("eduardo costa")

    assert detail["status"] == "national_only"
    assert {item["local"] for item in detail["fields"]} == {None}
    assert {item["differs"] for item in detail["fields"]} == {None}
    assert detail["received_at"] == {"local": None, "national": None}


def test_nome_de_registro_cpf_e_sexo_diferentes_aparecem_sem_valor(published) -> None:
    detail = published.detail("beatriz lima")

    fields = _fields(detail)
    assert detail["name"] == "BEATRIZ LIMA"
    for attribute in ("name", "sex", "cpf"):
        found = fields[attribute]
        assert (found["differs"], found["withheld"]) == (True, True)
        assert (found["local"], found["national"]) == (None, None)
    assert "REGISTRO" not in str(detail)


def test_sem_nacional_a_comparacao_vem_nula_e_o_filtro_e_recusado(api: AssignmentsApi) -> None:
    api.stack.publish(reconcile(LOCAL, None).published())

    overview, page = api.json(OVERVIEW), api.search()

    assert overview["missing_sources"] == [NATIONAL]
    assert (overview["local_assignments"], overview["professionals"]) == (4, 4)
    for name in ("situations", "fields", "national_assignments"):
        assert overview[name] is None
    assert {item["situations"] for item in overview["by_establishment"]} == {None}
    assert (page["total"], page["counts"]) == (4, None)
    assert {item["status"] for item in page["items"]} == {None}
    for body in ({"status": "local_only"}, {"field": "occupation"}):
        refused = api.post(body)
        assert (refused.status_code, refused.json()) == (409, {"detail": "comparison_unavailable"})


def test_publicacao_anterior_sem_nome_de_estabelecimento_continua_legivel(api) -> None:
    reconciled = reconcile(LOCAL, NATIONAL_ROWS)
    old = reconciled.frames["cnes.parquet"].drop("ESTABELECIMENTO", "TIPO_UNIDADE")
    api.stack.publish(Published("run-1", frames=reconciled.frames | {"cnes.parquet": old}))

    assert {item["name"] for item in api.json(OVERVIEW)["by_establishment"]} == {None}


def test_vinculo_sem_cnes_nao_derruba_as_rotas(api: AssignmentsApi) -> None:
    api.stack.publish(reconcile([*LOCAL, row(6, CNES=None)], NATIONAL_ROWS).published())

    assert api.json(OVERVIEW)["by_establishment"][-1]["cnes"] is None
    assert api.detail("pessoa 00006")["cnes"] is None


def test_republicacao_invalida_o_id_e_a_nova_busca_o_renova(published) -> None:
    [old] = published.search(q="ana")["items"]
    published.stack.publish(
        Published("run-2", created_at=NOW, frames=reconcile(LOCAL[:1], [], "run-2").frames)
    )

    stale = published.get(f"/assignments/{old['id']}?competencia=2026-09")

    assert (stale.status_code, stale.json()) == (404, {"detail": "assignment_not_found"})
    assert published.detail("ana ribeiro")["status"] == "local_only"
    assert published.json(OVERVIEW)["local_assignments"] == 1


def test_outro_tenant_e_negado_sem_ler_dados(published) -> None:
    [item] = published.search(q="ana")["items"]
    published.recorder.calls.clear()

    responses = [
        published.get(OVERVIEW, tenant=OTHER),
        published.get(WORKFORCE, tenant=OTHER),
        published.get(f"/assignments/{item['id']}?competencia=2026-09", tenant=OTHER),
        published.post({}, tenant=OTHER),
    ]

    assert {response.status_code for response in responses} == {403}
    assert [call.operation for call in published.recorder.calls] == ["GetItem"] * 4


def test_entitlement_revogado_ou_publicacao_vencida_negam_todas_as_rotas(published) -> None:
    published.stack.publish(
        Published(
            "run-velha",
            "2026-08",
            NOW - timedelta(days=32),
            NOW - timedelta(days=31),
            frames=reconcile(LOCAL, NATIONAL_ROWS, "run-velha").frames,
        )
    )
    published.read_only(retention_days=30)
    old = published.get("/overview?competencia=2026-08")
    allowed = published.get(OVERVIEW)
    published.revoke()
    denied = [published.get(OVERVIEW), published.get(WORKFORCE), published.post({})]

    assert allowed.status_code == 200
    for response in (old, *denied):
        assert (response.status_code, response.json()) == (
            403,
            {"detail": "serving_entitlement_denied"},
        )


def test_competencia_sem_publicacao_vira_404(published) -> None:
    published.stack.run(Published("run-aberta", "2026-10"), RunState.PROCESSING)

    for response in (
        published.get("/overview?competencia=2026-10"),
        published.get("/workforce?competencia=2026-10"),
        published.post({"competencia": "2026-10"}),
    ):
        assert (response.status_code, response.json()) == (
            404,
            {"detail": "competence_not_published"},
        )


def test_manifesto_sem_a_fonte_local_falha_fechado(api: AssignmentsApi) -> None:
    frames = reconcile(LOCAL, NATIONAL_ROWS).frames
    del frames["cnes_local.parquet"]
    api.stack.publish(Published("run-1", frames=frames))

    response = api.get(OVERVIEW)

    assert (response.status_code, response.json()) == (
        503,
        {"detail": "active_serving_unavailable"},
    )


@pytest.mark.parametrize(
    "body",
    [
        {"page_size": 101},
        {"page": 0},
        {"cnes": "1' OR 1"},
        {"status": "todos"},
        {"competencia": "2026-13"},
        {"extra": 1},
        {"q": cns(1) * 9},
    ],
)
def test_entrada_invalida_e_recusada_sem_ecoar_o_termo(api: AssignmentsApi, body) -> None:
    response = api.post({"q": f"NOME SECRETO {cns(1)}"} | body)

    assert response.status_code == 422
    assert "SECRETO" not in response.text
    assert cns(1) not in response.text


def test_cpf_e_cns_completos_nunca_aparecem_em_resposta_nem_log(published, caplog) -> None:
    caplog.set_level(logging.DEBUG)
    bodies = [published.get(OVERVIEW).text, published.get(WORKFORCE).text]
    bodies += [published.post({"q": term}).text for term in ("", cns(1), cpf(1), "registro")]
    bodies += [
        published.get(f"/assignments/{item['id']}?competencia=2026-09").text
        for item in published.search()["items"]
    ]

    exposed = "\n".join([*bodies, *(record.getMessage() for record in caplog.records)])
    for person in (1, 2, 3, 4, 5, 33):
        assert cpf(person) not in exposed
        assert cns(person) not in exposed
        assert cns(person)[:11] not in exposed


def test_so_as_rotas_nominais_registram_acesso_sem_o_termo(published, caplog) -> None:
    caplog.set_level(logging.INFO)
    published.json(OVERVIEW)
    published.json(WORKFORCE)
    assert "pii_access" not in caplog.text

    published.detail("ribeiro")
    published.search(q="ninguem")

    lines = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("pii_access")
    ]
    fixed = f"pii_access tenant_id={TENANT} subject={SUBJECT} route={BASE}/assignments"
    assert lines == [
        f"{fixed}/search run_id=run-1 rows=1",
        f"{fixed}/{{assignment_id}} run_id=run-1 rows=1",
        f"{fixed}/search run_id=run-1 rows=0",
    ]
    assert "ribeiro" not in caplog.text
    assert "ninguem" not in caplog.text


def test_leitura_usa_duas_consultas_e_le_o_s3_so_a_frio(published) -> None:
    hot = MEMBERSHIP | {"Query": 2}
    raw = published.stack.receive(Received("snap-1"))
    normalize_unit(published.stack, "run-1", (raw,))

    assert published.calls(WORKFORCE) == hot | {"GetObject": 3}
    assert published.calls(OVERVIEW) == MEMBERSHIP | {"Query": 3, "GetObject": 1}
    assert published.calls(OVERVIEW) == hot
    assert published.calls(WORKFORCE) == hot
    published.recorder.calls.clear()
    [item] = published.search(q="ana")["items"]
    assert dict(Counter(call.operation for call in published.recorder.calls)) == hot
    assert published.calls(f"/assignments/{item['id']}?competencia=2026-09") == hot


def test_tabela_e_classificada_uma_vez_para_todas_as_rotas(published) -> None:
    with patch.object(assignments, "classify", wraps=assignments.classify) as classified:
        published.json(OVERVIEW)
        published.json(OVERVIEW)
        published.json(WORKFORCE)
        published.detail("ana")

    assert classified.call_count == 1


def test_linha_so_nacional_de_quem_tem_nome_social_nao_mostra_o_de_registro(api) -> None:
    national = [*NATIONAL_ROWS, row(3, NOME_PROFISSIONAL="OUTRO REGISTRO", CNES="0000008")]
    api.stack.publish(reconcile(LOCAL, national).published())

    page = api.search(cnes="0000008")
    detail = api.json(f"/assignments/{page['items'][0]['id']}?competencia=2026-09")

    assert page["items"][0]["name"] == detail["name"] == "BEATRIZ LIMA"
    assert _fields(detail)["name"]["withheld"] is True
    assert "REGISTRO" not in f"{page}{detail}"
    assert api.search(q="outro reg")["items"] == []


def test_sem_vaga_responde_503_com_retry_after_e_a_vaga_volta(published) -> None:
    gate = ConcurrencyGate(0, 0.01)
    published.client.app.state.assignments_gate = gate

    busy = published.get(OVERVIEW)
    gate._slots.release()

    assert (busy.status_code, busy.json()) == (503, {"detail": "server_busy"})
    assert busy.headers["retry-after"] == "1"
    assert published.post({"page": 0}).status_code == 422
    assert published.get("/overview?competencia=2026-10").status_code == 404
    assert published.get(OVERVIEW).status_code == 200
    assert published.get("/competences").status_code == 200


def test_manifesto_raw_ausente_deixa_a_data_nula_e_nao_fica_em_cache(published) -> None:
    raw = published.stack.receive(Received("snap-1"))
    normalize_unit(published.stack, "run-1", (raw,))
    key = raw.object_key.replace("data.parquet", "manifest.json")
    client, bucket = published.stack.store._client, published.stack.bucket
    body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    client.delete_object(Bucket=bucket, Key=key)

    assert published.detail("ana")["received_at"]["local"] is None
    client.put_object(Bucket=bucket, Key=key, Body=body)
    assert published.detail("ana")["received_at"]["local"] == "2026-11-08T11:42:00Z"


@pytest.mark.parametrize(
    ("value", "masked"),
    [(cns(1), "•••• 0001"), (None, None), ("", None), ("1234", None), (" 1234 ", None)],
)
def test_cns_curto_ou_ausente_sai_nulo(value: str | None, masked: str | None) -> None:
    assert mask_cns(value) == masked


def test_coluna_obrigatoria_ausente_falha_fechado(api: AssignmentsApi) -> None:
    frames = reconcile(LOCAL, NATIONAL_ROWS).frames
    broken = frames["cnes.parquet"].drop("CBO")
    api.stack.publish(Published("run-1", frames=frames | {"cnes.parquet": broken}))

    response = api.get(OVERVIEW)

    assert (response.status_code, response.json()) == (
        503,
        {"detail": "active_serving_unavailable"},
    )
