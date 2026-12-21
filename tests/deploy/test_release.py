"""release.json: registro por tree no build e release.json do bundle de promoção."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from deploy.release import (
    ReleaseError,
    build_record,
    load_record,
    main,
    next_prod_tag,
    promotion_id,
    promotion_release,
    resolve_tree,
)
from deploy.schema import ValidationError

ROOT = Path(__file__).resolve().parents[2]
TREE = "a" * 40
COMMIT = "b" * 40
GHCR = "ghcr.io/viniclus/cnesdata"
IMAGES = {
    "central_api": f"{GHCR}/central_api@sha256:{'1' * 64}",
    "data_processor": f"{GHCR}/data_processor@sha256:{'2' * 64}",
    "dashboard_dist": f"{GHCR}/dashboard-dist@sha256:{'3' * 64}",
}


def test_registro_do_build_tem_tree_commit_e_tres_digests_sem_promotion_id() -> None:
    record = build_record(TREE, COMMIT, IMAGES)
    assert record == {"schema_version": 1, "tree": TREE, "commit": COMMIT, "images": IMAGES}


@pytest.mark.parametrize(
    "images",
    [
        {**IMAGES, "central_api": f"{GHCR}/central_api:tree-{TREE}"},
        {**IMAGES, "data_processor": f"{GHCR}/data_processor@sha256:{'2' * 63}"},
        {key: value for key, value in IMAGES.items() if key != "dashboard_dist"},
        {**IMAGES, "extra": IMAGES["central_api"]},
    ],
    ids=["tag-sem-digest", "digest-curto", "sem-dist", "imagem-extra"],
)
def test_registro_recusa_imagem_fora_do_contrato(images: dict[str, str]) -> None:
    with pytest.raises(ValidationError):
        build_record(TREE, COMMIT, images)


def test_release_da_promocao_acrescenta_so_o_promotion_id() -> None:
    record = build_record(TREE, COMMIT, IMAGES)
    identifier = promotion_id(datetime(2026, 12, 15, 10, 30, 5, tzinfo=UTC), TREE)
    assert identifier == "20261215T103005Z-aaaaaaaaaaaa"
    assert promotion_release(record, identifier) == {**record, "promotion_id": identifier}


@pytest.mark.parametrize("identifier", ["../x", "20261215T103005Z-AAAAAAAAAAAA", "", "a/b"])
def test_promotion_id_fora_do_padrao_e_recusado(identifier: str) -> None:
    with pytest.raises(ValidationError, match="promotion_id"):
        promotion_release(build_record(TREE, COMMIT, IMAGES), identifier)


def test_registro_lido_do_artefato_nao_pode_trazer_promotion_id() -> None:
    record = build_record(TREE, COMMIT, IMAGES) | {"promotion_id": "20261215T103005Z-aaaaaaaaaaaa"}
    with pytest.raises(ValidationError, match="promotion_id"):
        load_record(json.dumps(record).encode(), TREE)


def test_registro_de_outra_tree_e_recusado() -> None:
    raw = json.dumps(build_record(TREE, COMMIT, IMAGES)).encode()
    with pytest.raises(ReleaseError, match="tree"):
        load_record(raw, "c" * 40)


def test_registro_com_json_invalido_e_recusado() -> None:
    with pytest.raises(ReleaseError, match="json"):
        load_record(b"{", TREE)


def test_proxima_tag_prod_incrementa_so_o_dia() -> None:
    tags = ["prod/2026-12-14.3", "prod/2026-12-15.1", "prod/2026-12-15.2", "prod/2026-12-15.x"]
    assert next_prod_tag(tags, date(2026, 12, 15)) == "prod/2026-12-15.3"
    assert next_prod_tag(tags, date(2026, 12, 16)) == "prod/2026-12-16.1"


def test_tree_vazia_usa_o_head_e_tag_prod_resolve_a_tree_da_tag() -> None:
    seen: list[str] = []

    def rev_parse(expression: str) -> str:
        seen.append(expression)
        return "d" * 40 + "\n"

    assert resolve_tree("", rev_parse) == "d" * 40
    assert resolve_tree("prod/2026-12-15.2", rev_parse) == "d" * 40
    assert resolve_tree("e" * 40, rev_parse) == "e" * 40
    assert seen == ["HEAD^{tree}", "refs/tags/prod/2026-12-15.2^{tree}"]


@pytest.mark.parametrize("value", ["main", "prod/2026-12-15", "E" * 40, "HEAD~1"])
def test_release_tree_fora_do_formato_e_recusada(value: str) -> None:
    with pytest.raises(ReleaseError, match="release_tree"):
        resolve_tree(value, lambda _: "d" * 40)


def test_cli_grava_registro_e_release_da_promocao(tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    compose = tmp_path / "compose.yaml"
    arguments = [
        "record",
        "--tree",
        TREE,
        "--commit",
        COMMIT,
        "--out",
        str(record),
        "--compose",
        str(ROOT / "deploy/api/compose.yaml"),
        "--compose-out",
        str(compose),
    ]
    for name, value in IMAGES.items():
        arguments += [f"--{name.replace('_', '-')}", value]
    assert main(arguments) == 0
    assert f"image: {IMAGES['central_api']}\n" in compose.read_text()
    bundle = tmp_path / "release.json"
    identifier = "20261215T103005Z-aaaaaaaaaaaa"
    promote = ["promote", "--record", str(record), "--tree", TREE, "--promotion-id", identifier]
    assert main([*promote, "--out", str(bundle)]) == 0
    assert json.loads(bundle.read_text())["promotion_id"] == identifier
    assert bundle.read_bytes().endswith(b"}\n")


def test_cli_field_valida_antes_de_imprimir(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    record = tmp_path / "record.json"
    record.write_text(json.dumps(build_record(TREE, COMMIT, IMAGES)))
    field = ["field", "--record", str(record), "--tree", TREE, "--name"]
    assert main([*field, "images.data_processor"]) == 0
    assert capsys.readouterr().out == IMAGES["data_processor"] + "\n"
    with pytest.raises(ReleaseError, match="field"):
        main([*field, "images.unknown"])
