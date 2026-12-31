"""Contrato do serviço Compose da camada de emulação Floci (PROD-013)."""

from __future__ import annotations

import configparser
from pathlib import Path
from typing import Any

import yaml

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = _ROOT / "docker-compose.yml"
_PYTEST_INI = _ROOT / "pytest.ini"
_IMAGE = "floci/floci:2.2.0@sha256:e97cd0c1dc2aa14e7697fb5ef5018404c4d6345169dbd276315f0bed2c7b0520"
_ENDPOINT = "http://127.0.0.1:4577"


def _load(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _service() -> dict[str, Any]:
    return _load(_COMPOSE)["services"]["floci"]


def test_servico_floci_fixa_imagem_por_tag_e_digest() -> None:
    assert _service()["image"] == _IMAGE


def test_servico_floci_publica_somente_loopback_sem_colidir_com_localstack() -> None:
    assert _service()["ports"] == ["127.0.0.1:4577:4566"]


def test_servico_floci_fica_isolado_no_proprio_profile() -> None:
    services = _load(_COMPOSE)["services"]
    floci_services = {
        name for name, definition in services.items() if "floci" in definition.get("profiles", ())
    }

    assert _service()["profiles"] == ["floci"]
    assert floci_services == {"floci"}


def test_servico_floci_roda_em_memoria_sem_volume_nem_socket_docker() -> None:
    service = _service()

    assert "volumes" not in service
    assert "docker.sock" not in str(service)
    assert service["environment"]["FLOCI_STORAGE_MODE"] == "memory"


def test_servico_floci_liga_enforcement_iam_e_assinatura_sigv4() -> None:
    environment = _service()["environment"]

    assert environment["FLOCI_SERVICES_IAM_ENFORCEMENT_ENABLED"] == "true"
    assert environment["FLOCI_AUTH_VALIDATE_SIGNATURES"] == "true"
    assert environment["FLOCI_DEFAULT_REGION"] == "us-east-2"
    assert environment["FLOCI_DEFAULT_ACCOUNT_ID"] == "000000000000"
    assert environment["FLOCI_BASE_URL"] == _ENDPOINT


def test_servico_floci_usa_healthcheck_embutido_da_imagem() -> None:
    healthcheck = _service()["healthcheck"]

    assert healthcheck["test"] == ["CMD", "/usr/local/bin/healthcheck.sh"]


def test_emuladores_do_profile_aws_test_permanecem_intactos() -> None:
    services = _load(_COMPOSE)["services"]

    assert services["dynamodb-local"]["ports"] == ["127.0.0.1:18000:8000"]
    assert services["localstack"]["ports"] == ["127.0.0.1:4566:4566"]
    for name in ("dynamodb-local", "localstack"):
        assert services[name]["profiles"] == ["aws-test"]


def test_pytest_ini_declara_marker_floci() -> None:
    parser = configparser.ConfigParser()
    parser.read(_PYTEST_INI, encoding="utf-8")
    lines = parser["pytest"]["markers"].splitlines()

    assert any(line.strip().startswith("floci:") for line in lines)
