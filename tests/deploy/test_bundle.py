"""Bundle de promoção: compose da API, config.json e os três arquivos do artefato."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from deploy.bundle import BundleError, main, render_config
from deploy.release import IMAGE_PLACEHOLDER, ReleaseError, build_record, dumps, render_compose

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "deploy/api/compose.yaml"
IMAGE = f"ghcr.io/viniclus/cnesdata/central_api@sha256:{'1' * 64}"
TREE = "a" * 40
IMAGES = {
    "central_api": IMAGE,
    "data_processor": f"ghcr.io/viniclus/cnesdata/data_processor@sha256:{'2' * 64}",
    "dashboard_dist": f"ghcr.io/viniclus/cnesdata/dashboard-dist@sha256:{'3' * 64}",
}
CONFIG = {"PROFILE": "aws", "AWS_REGION": "us-east-2", "AUTH_MODE": "oidc"}
FORBIDDEN = ("ports", "networks", "container_name", "env_file", "build", "network_mode")


def _rendered() -> dict[str, Any]:
    return yaml.safe_load(render_compose(TEMPLATE.read_text(encoding="utf-8"), IMAGE))


def test_compose_tem_um_unico_servico_api_com_imagem_por_digest() -> None:
    compose = _rendered()
    assert set(compose) == {"services"}
    assert set(compose["services"]) == {"api"}
    assert compose["services"]["api"]["image"] == IMAGE


def test_compose_aplica_o_hardening_do_contrato() -> None:
    api = _rendered()["services"]["api"]
    assert api["user"] == "10001:10001"
    assert api["read_only"] is True
    assert api["cap_drop"] == ["ALL"]
    assert api["security_opt"] == ["no-new-privileges:true"]
    assert api["init"] is True
    assert api["cpus"] == 1.0
    assert api["mem_limit"] == "1g"
    assert api["pids_limit"] == 256
    assert api["restart"] == "unless-stopped"
    assert api["healthcheck"]["test"][0] == "CMD"
    assert api["logging"]["driver"] == "json-file"


def test_compose_monta_tmp_em_memoria_para_o_upload_raw() -> None:
    api = _rendered()["services"]["api"]
    assert api["tmpfs"] == ["/tmp:rw,noexec,nosuid,nodev,size=256m"]  # noqa: S108


def test_compose_so_monta_o_config_json_relativo() -> None:
    api = _rendered()["services"]["api"]
    assert api["volumes"] == ["./config.json:/run/config/config.json:ro"]
    assert [key for key in FORBIDDEN if key in api] == []


def test_compose_nao_conhece_caminho_do_host_nem_a_plataforma() -> None:
    text = TEMPLATE.read_text(encoding="utf-8")
    for needle in ("/run/personal", "/etc/", "/opt/", "18081", "18082", "cnesdata-blue"):
        assert needle not in text


def test_render_exige_um_unico_marcador_e_imagem_por_digest() -> None:
    template = TEMPLATE.read_text(encoding="utf-8")
    assert template.count(IMAGE_PLACEHOLDER) == 1
    with pytest.raises(ReleaseError, match="image"):
        render_compose(template, "ghcr.io/viniclus/cnesdata/central_api:latest")
    with pytest.raises(ReleaseError, match="placeholder"):
        render_compose(template + f"# {IMAGE_PLACEHOLDER}\n", IMAGE)


def test_config_json_e_canonico_sem_newline_final() -> None:
    raw = render_config(json.dumps(CONFIG).encode())
    assert raw == json.dumps(CONFIG, sort_keys=True, separators=(",", ":")).encode()


@pytest.mark.parametrize(
    "output",
    [
        b"null",
        b"[]",
        b'{"PROFILE": 1}',
        b'{"PROFILE": null}',
        b'{"lower": "x"}',
        b'{"AWS_ACCESS_KEY_ID": "x"}',
        b"{",
    ],
    ids=["null", "lista", "numero", "nulo", "chave-minuscula", "autoridade", "json"],
)
def test_config_json_fora_do_contrato_do_loader_e_recusado(output: bytes) -> None:
    with pytest.raises(BundleError, match="config"):
        render_config(output)


def test_cli_monta_os_tres_arquivos_do_bundle(tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    record.write_bytes(dumps(build_record(TREE, "b" * 40, IMAGES)))
    output = tmp_path / "tofu-output.json"
    output.write_text(json.dumps(CONFIG))
    bundle = tmp_path / "bundle"
    identifier = "20261215T103005Z-aaaaaaaaaaaa"
    arguments = ["--record", str(record), "--tree", TREE, "--promotion-id", identifier]
    arguments += ["--compose", str(TEMPLATE), "--config-output", str(output), "--out", str(bundle)]
    assert main(arguments) == 0
    assert sorted(path.name for path in bundle.iterdir()) == [
        "compose.yaml",
        "config.json",
        "release.json",
    ]
    release = json.loads((bundle / "release.json").read_text())
    compose = yaml.safe_load((bundle / "compose.yaml").read_text())
    assert compose["services"]["api"]["image"] == release["images"]["central_api"]
    assert release["promotion_id"] == identifier
    config = (bundle / "config.json").read_bytes()
    assert (
        hashlib.sha256(config).hexdigest()
        == hashlib.sha256(render_config(json.dumps(CONFIG).encode())).hexdigest()
    )


def test_cli_nao_grava_bundle_parcial_quando_config_e_invalido(tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    record.write_bytes(dumps(build_record(TREE, "b" * 40, IMAGES)))
    output = tmp_path / "tofu-output.json"
    output.write_text("null")
    bundle = tmp_path / "bundle"
    arguments = [
        "--record",
        str(record),
        "--tree",
        TREE,
        "--promotion-id",
        "20261215T103005Z-aaaaaaaaaaaa",
        "--compose",
        str(TEMPLATE),
        "--config-output",
        str(output),
        "--out",
        str(bundle),
    ]
    with pytest.raises(BundleError):
        main(arguments)
    assert not bundle.exists()
