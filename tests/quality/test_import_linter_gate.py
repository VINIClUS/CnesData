"""Gate do import-linter: contratos reais travados e import proibido bloqueado sem ratchet."""

from __future__ import annotations

import configparser
import os
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_PREFIXO_CONTRATO = "importlinter:contract:"
_APPS = ["central_api", "data_processor", "billing_worker"]
_PROIBIDOS_NO_DOMINIO = {
    "cnes_infra",
    "boto3",
    "botocore",
    "httpx",
    "fdb",
    "fastapi",
    "requests",
    "http",
    "starlette",
    "types_boto3_s3",
    "types_boto3_dynamodb",
    "stripe",
    "dbfread",
    "datasus_dbc",
    "urllib",
    "ftplib",
    "socket",
    "ssl",
    "jose",
    "dotenv",
}
_CHAVES_DE_CONTRATO_PROIBIDO = {"name", "type", "source_modules", "forbidden_modules"}
_CHAVES_DE_FACHADA = {"name", "type", "protected_modules", "allowed_importers"}
# Contrato -> componente que só se importa pela fachada (`pacote.*` protegido).
_FACHADAS = {
    "fachada-dominio-auth": "cnes_domain.auth",
    "fachada-dominio-contracts": "cnes_domain.contracts",
    "fachada-dominio-control-plane": "cnes_domain.control_plane",
    "fachada-dominio-environment-gate": "cnes_domain.environment_gate",
    "fachada-dominio-execution": "cnes_domain.execution",
    "fachada-dominio-kernel": "cnes_domain.kernel",
    "fachada-dominio-models": "cnes_domain.models",
    "fachada-dominio-outbox": "cnes_domain.outbox",
    "fachada-dominio-pipeline": "cnes_domain.pipeline",
    "fachada-dominio-ports": "cnes_domain.ports",
    "fachada-dominio-public-leads": "cnes_domain.public_leads",
    "fachada-dominio-runtime": "cnes_domain.runtime",
    "fachada-dominio-source-catalog": "cnes_domain.source_catalog",
}
_ORQUESTRACAO = "cnes_domain.orchestration"
_FRAMES_DE_ORQUESTRACAO = {f"{_ORQUESTRACAO}.mode_canary"}
_CHAVES_POR_SECAO = {
    "importlinter": {"root_packages", "include_external_packages"},
    f"{_PREFIXO_CONTRATO}dominio-sem-infra": _CHAVES_DE_CONTRATO_PROIBIDO,
    f"{_PREFIXO_CONTRATO}camadas": {"name", "type", "layers"},
    f"{_PREFIXO_CONTRATO}apps-independentes": {"name", "type", "modules"},
    f"{_PREFIXO_CONTRATO}contratos-sem-interno": _CHAVES_DE_CONTRATO_PROIBIDO,
    f"{_PREFIXO_CONTRATO}dominio-sem-ciclo": {"name", "type", "ancestors"},
    f"{_PREFIXO_CONTRATO}fachada-dominio-orchestration": _CHAVES_DE_FACHADA,
    f"{_PREFIXO_CONTRATO}frame-mode-canary": _CHAVES_DE_FACHADA,
    **{f"{_PREFIXO_CONTRATO}{nome}": _CHAVES_DE_FACHADA for nome in _FACHADAS},
}
_LINT_IMPORTS = Path(sys.executable).parent / "lint-imports"
_CONFIG = """
[importlinter]
root_packages =
    qlt_dominio
    qlt_infra
include_external_packages = True

[importlinter:contract:dominio-sem-infra]
name = dominio sem infra nem HTTP
type = forbidden
source_modules =
    qlt_dominio
forbidden_modules =
    qlt_infra
    httpx
"""


def _lint(
    raiz: Path, codigo_do_dominio: str, config: str = _CONFIG
) -> subprocess.CompletedProcess[str]:
    for pacote in ("qlt_dominio", "qlt_infra"):
        (raiz / pacote).mkdir(exist_ok=True)
        (raiz / pacote / "__init__.py").write_text("", encoding="utf-8")
    (raiz / "qlt_dominio" / "regras.py").write_text(codigo_do_dominio, encoding="utf-8")
    (raiz / ".importlinter").write_text(config, encoding="utf-8")
    caminho = os.pathsep.join(filter(None, [str(raiz), os.environ.get("PYTHONPATH")]))
    return subprocess.run(  # noqa: S603 - lint-imports do próprio venv
        [str(_LINT_IMPORTS), "--no-logo", "--no-cache", ".importlinter"],
        cwd=raiz,
        env={**os.environ, "PYTHONPATH": caminho},
        capture_output=True,
        text=True,
        check=False,
    )


def test_dominio_sem_import_proibido_passa(tmp_path: Path) -> None:
    result = _lint(tmp_path, "import json\n")

    assert result.returncode == 0, result.stdout + result.stderr
    assert "1 kept, 0 broken" in result.stdout


@pytest.mark.parametrize(
    ("codigo", "proibido"),
    [("from qlt_infra import x\n", "qlt_infra"), ("import httpx\n", "httpx")],
)
def test_import_proibido_semeado_no_dominio_falha(
    tmp_path: Path, codigo: str, proibido: str
) -> None:
    result = _lint(tmp_path, codigo)

    assert result.returncode == 1
    assert f"qlt_dominio.regras -> {proibido}" in result.stdout


def _config_real() -> configparser.ConfigParser:
    parser = configparser.ConfigParser()
    assert parser.read(_ROOT / ".importlinter", encoding="utf-8"), "importlinter_config_ausente"
    return parser


def _contrato(parser: configparser.ConfigParser, contrato_id: str) -> configparser.SectionProxy:
    secao = f"{_PREFIXO_CONTRATO}{contrato_id}"
    assert parser.has_section(secao), f"contrato_ausente id={contrato_id}"
    return parser[secao]


def _lista(valor: str) -> list[str]:
    return [linha.strip() for linha in valor.splitlines() if linha.strip()]


def _chaves_fora_do_esperado(parser: configparser.ConfigParser) -> dict[str, set[str]]:
    divergentes: dict[str, set[str]] = {}
    for secao, esperadas in _CHAVES_POR_SECAO.items():
        presentes = set(parser[secao]) if parser.has_section(secao) else set()
        if presentes != esperadas:
            divergentes[secao] = presentes ^ esperadas
    return divergentes


def test_config_real_tem_so_as_chaves_esperadas_em_cada_secao() -> None:
    parser = _config_real()

    assert _chaves_fora_do_esperado(parser) == {}
    assert set(parser.sections()) == set(_CHAVES_POR_SECAO)


@pytest.mark.parametrize(("contrato_id", "componente"), _FACHADAS.items())
def test_componente_so_e_importado_pela_fachada(contrato_id: str, componente: str) -> None:
    contrato = _contrato(_config_real(), contrato_id)

    assert contrato["type"] == "protected"
    assert _lista(contrato["protected_modules"]) == [f"{componente}.*"]
    assert _lista(contrato["allowed_importers"]) == [componente]


def test_orquestracao_protege_todo_modulo_menos_o_frame_isolado() -> None:
    contrato = _contrato(_config_real(), "fachada-dominio-orchestration")
    pasta = _ROOT / "packages/cnes_domain/src/cnes_domain/orchestration"
    modulos = {f"{_ORQUESTRACAO}.{p.stem}" for p in pasta.glob("*.py") if p.stem != "__init__"}

    assert set(_lista(contrato["protected_modules"])) == modulos - _FRAMES_DE_ORQUESTRACAO
    assert _lista(contrato["allowed_importers"]) == [_ORQUESTRACAO]


def test_todo_componente_do_dominio_sem_subpacote_tem_fachada_travada() -> None:
    raiz = _ROOT / "packages/cnes_domain/src/cnes_domain"
    componentes = {f"cnes_domain.{p.parent.name}" for p in raiz.glob("*/__init__.py")}

    travados = set(_FACHADAS.values()) | {_ORQUESTRACAO}
    assert componentes - travados == {"cnes_domain.billing", "cnes_domain.processing"}


_FACHADA_SEMEADA = """
[importlinter]
root_packages =
    qlt_dominio
    qlt_infra

[importlinter:contract:fachada]
name = fachada
type = protected
protected_modules =
    qlt_dominio.*
allowed_importers =
    qlt_dominio
"""


@pytest.mark.parametrize(
    "atalho",
    [
        "from qlt_dominio.regras import x\n",
        "def f():\n    from qlt_dominio.regras import x\n",
        "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    import qlt_dominio.regras\n",
    ],
    ids=["direto", "tardio", "so-de-tipo"],
)
def test_import_que_pula_a_fachada_falha(tmp_path: Path, atalho: str) -> None:
    infra = tmp_path / "qlt_infra"
    infra.mkdir()
    (infra / "uso.py").write_text("from qlt_dominio import x\n", encoding="utf-8")
    assert _lint(tmp_path, "x = 1\n", _FACHADA_SEMEADA).returncode == 0
    (infra / "atalho.py").write_text(atalho, encoding="utf-8")

    result = _lint(tmp_path, "x = 1\n", _FACHADA_SEMEADA)

    assert result.returncode == 1
    assert "qlt_infra.atalho -> qlt_dominio.regras" in result.stdout


@pytest.mark.parametrize(
    ("secao", "chave", "valor"),
    [
        ("dominio-sem-infra", "ignore_imports", "cnes_domain.tenant -> boto3"),
        ("dominio-sem-infra", "ignored_imports", "cnes_domain.tenant -> boto3"),
        ("dominio-sem-infra", "allowed_imports", "cnes_domain.tenant -> boto3"),
        ("dominio-sem-infra", "as_packages", "False"),
        ("dominio-sem-infra", "allow_indirect_imports", "True"),
        ("camadas", "ignore_imports", "cnes_domain -> central_api"),
        ("contratos-sem-interno", "allowed_imports", "cnes_contracts -> cnes_domain"),
        ("", "exclude_type_checking_imports", "True"),
    ],
)
def test_trava_recusa_valvula_de_escape_na_config_real(secao: str, chave: str, valor: str) -> None:
    parser = _config_real()
    nome = f"{_PREFIXO_CONTRATO}{secao}" if secao else "importlinter"
    parser.set(nome, chave, valor)

    assert _chaves_fora_do_esperado(parser) == {nome: {chave}}


def test_config_real_analisa_todos_os_pacotes_com_dependencias_externas() -> None:
    sessao = _config_real()["importlinter"]

    assert _lista(sessao["root_packages"]) == [
        "cnes_contracts",
        "cnes_domain",
        "cnes_infra",
        *_APPS,
    ]
    assert sessao.getboolean("include_external_packages")


def test_config_real_proibe_infra_drivers_http_e_sdks_no_dominio() -> None:
    contrato = _contrato(_config_real(), "dominio-sem-infra")

    assert contrato["type"] == "forbidden"
    assert _lista(contrato["source_modules"]) == ["cnes_domain"]
    assert set(_lista(contrato["forbidden_modules"])) == _PROIBIDOS_NO_DOMINIO


def test_config_real_mantem_camadas_apps_independentes_e_contratos_sem_interno() -> None:
    parser = _config_real()
    camadas = _contrato(parser, "camadas")
    apps = _contrato(parser, "apps-independentes")
    contratos = _contrato(parser, "contratos-sem-interno")

    assert camadas["type"] == "layers"
    assert _lista(camadas["layers"]) == [
        " : ".join(_APPS),
        "cnes_infra",
        "cnes_domain",
        "cnes_contracts",
    ]
    assert apps["type"] == "independence"
    assert _lista(apps["modules"]) == _APPS
    assert contratos["type"] == "forbidden"
    assert _lista(contratos["source_modules"]) == ["cnes_contracts"]
    assert set(_lista(contratos["forbidden_modules"])) == {"cnes_domain", "cnes_infra", *_APPS}
