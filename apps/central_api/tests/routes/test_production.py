"""E2E em moto: da publicação de SIA, BPA, SIHD e CNES até GET /production."""

from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta

import pytest

from apps.central_api.tests.dashboard_support import NOW, Published, Stack
from apps.central_api.tests.iam_route_trace import recorded_api
from apps.central_api.tests.production_support import BPA, CNES, SIA, SIHD
from apps.central_api.tests.routes.test_dashboard_reads import MEMBERSHIP, OTHER, Api

PATH = "/production?competencia=2026-09"
FRAMES = {"sia": SIA, "bpa": BPA, "sihd": SIHD, "cnes": CNES}
MONTHS = ("2026-04", "2026-05", "2026-06", "2026-07", "2026-08", "2026-09")


@pytest.fixture
def api(session_root_ca) -> Iterator[Api]:
    stack = Stack()
    with recorded_api(session_root_ca, stack.create) as (client, recorder):
        yield Api(client, recorder, stack)


def _published(dataset: str, competencia: str = "2026-09") -> Published:
    return Published(
        f"run-{dataset}-{competencia}",
        competencia,
        dataset=dataset,
        frames={f"{dataset}.parquet": FRAMES[dataset]},
    )


def _publish_all(api: Api) -> None:
    for dataset in FRAMES:
        api.stack.publish(_published(dataset))


def test_producao_vai_do_parquet_publicado_ate_a_resposta(api: Api) -> None:
    _publish_all(api)
    api.stack.publish(_published("sia", "2026-08"))

    body = api.json(PATH)

    assert body["competencia"] == "2026-09"
    assert body["missing_sources"] == []
    assert body["publications"][0] == {
        "dataset": "sia",
        "run_id": "run-sia-2026-09",
        "published_at": "2026-11-08T11:42:00Z",
    }
    assert body["approved_value"] == {
        "sia": {"cents": 50_000, "previous_cents": 50_000},
        "sihd": {"cents": 110_501, "previous_cents": None},
        "total": {"cents": 160_501, "previous_cents": None},
    }
    assert body["procedures"] == {"ambulatory": 49, "hospital": 8}
    assert body["admissions"]["total"] == 3
    assert body["possible_overlap"]["possible_overlap_rows"] == 7
    assert [point["competencia"] for point in body["series"]] == list(MONTHS)
    assert body["series"][-2] == {"competencia": "2026-08", "sia_cents": 50_000, "sihd_cents": None}


def test_resposta_nao_traz_aih_nem_cpf(api: Api) -> None:
    _publish_all(api)

    text = api.get(PATH).text

    assert "M1." not in text
    assert "11122233344" not in text


def test_competencia_sem_publicacao_responde_200_com_tudo_ausente(api: Api) -> None:
    body = api.json(PATH)

    assert body["missing_sources"] == ["sia", "bpa", "sihd", "cnes"]
    assert body["publications"] == []
    assert body["approved_value"]["total"] == {"cents": None, "previous_cents": None}
    assert body["admissions"] is None


def test_publicacao_nova_da_competencia_substitui_a_anterior(api: Api) -> None:
    old = replace(_published("sihd"), run_id="run-antiga", created_at=NOW - timedelta(days=1))
    api.stack.publish(old)
    api.stack.publish(_published("sihd"))

    assert [item["run_id"] for item in api.json(PATH)["publications"]] == ["run-sihd-2026-09"]


def test_chamadas_sao_fixas_e_o_s3_so_e_lido_a_frio(api: Api) -> None:
    for month in MONTHS:
        api.stack.publish(_published("sia", month))
        api.stack.publish(_published("sihd", month))
    api.stack.publish(_published("bpa"))
    api.stack.publish(_published("cnes"))

    cold, hot = api.calls(PATH), api.calls(PATH)

    assert cold == MEMBERSHIP | {"Query": 2, "GetObject": 2 * 14}
    assert hot == MEMBERSHIP | {"Query": 2}


def test_outro_tenant_e_negado_sem_ler_dados(api: Api) -> None:
    _publish_all(api)
    api.recorder.calls.clear()

    response = api.get(PATH, tenant=OTHER)

    assert (response.status_code, response.json()) == (403, {"detail": "tenant_not_allowed"})
    assert [call.operation for call in api.recorder.calls] == ["GetItem"]


def test_entitlement_revogado_nega_antes_de_ler(api: Api) -> None:
    _publish_all(api)
    api.revoke()
    api.recorder.calls.clear()

    response = api.get(PATH)

    assert response.status_code == 403
    assert response.json() == {"detail": "serving_entitlement_denied"}
    assert [call.operation for call in api.recorder.calls] == ["GetItem"]


def test_publicacao_fora_da_retencao_conta_como_ausente(api: Api) -> None:
    expired = NOW - timedelta(days=31)
    api.stack.publish(replace(_published("sia"), published_at=expired))
    api.stack.publish(_published("sihd"))
    api.read_only(retention_days=30)

    body = api.json(PATH)

    assert body["missing_sources"] == ["sia", "bpa", "cnes"]
    assert body["approved_value"]["sia"]["cents"] is None


def test_competencia_anterior_fora_da_retencao_vira_lacuna(api: Api) -> None:
    expired = NOW - timedelta(days=31)
    api.stack.publish(replace(_published("sihd", "2026-08"), published_at=expired))
    api.stack.publish(_published("sihd"))
    api.read_only(retention_days=30)

    body = api.json(PATH)

    assert body["series"][-2]["sihd_cents"] is None
    assert body["approved_value"]["sihd"] == {"cents": 110_501, "previous_cents": None}


def test_retencao_nega_quando_toda_a_competencia_venceu(api: Api) -> None:
    api.stack.publish(replace(_published("sia"), published_at=NOW - timedelta(days=31)))
    api.stack.publish(_published("sia", "2026-08"))
    api.read_only(retention_days=30)

    response = api.get(PATH)

    assert (response.status_code, response.json()) == (
        403,
        {"detail": "serving_entitlement_denied"},
    )


def test_shadow_observa_a_publicacao_mais_nova_da_competencia(api: Api) -> None:
    api.stack.publish(replace(_published("sia"), published_at=NOW - timedelta(days=2)))
    api.stack.publish(_published("sihd"))
    seen = api.shadow()

    api.json(PATH)

    assert len(seen) == 1
    assert seen[0].retention_anchor is not None
    assert seen[0].retention_anchor() == NOW


def test_objeto_adulterado_vira_503(api: Api) -> None:
    api.stack.publish(replace(_published("sia"), corrupt=True))

    assert api.get(PATH).status_code == 503


@pytest.mark.parametrize("value", ["", "?competencia=2026-13", "?competencia=202609"])
def test_competencia_invalida_e_recusada(api: Api, value: str) -> None:
    assert api.get(f"/production{value}").status_code == 422
