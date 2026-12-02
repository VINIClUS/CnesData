"""Validação do static-promotion.tf sobre o static_promotion composto pelo infra-ansible."""

import json
import re
import shutil
from copy import deepcopy
from pathlib import Path

import pytest

from tests.production.infra._processing_native import _native_plan_events, _native_result
from tests.production.infra._static_promotion_iam_model import (
    suites_isoladas,
    verificar_cobertura_nativa,
    verificar_rejeicao_nativa,
)

CENARIO = Path(__file__).resolve().parents[2] / "fixtures/static-promotion-cross-repo"
RENDER = json.loads((CENARIO / "render.json").read_text())
ENTRADA = RENDER["input"]
BOOTSTRAP = RENDER["bootstrap"]
FRAGMENTO = RENDER["fragment_v4"]
PRODUTOR = RENDER["provenance"]["producer_sha"]
CONTA = RENDER["provenance"]["synthetic"]["account_id"]
PRINCIPAL = f"arn:aws:iam::{CONTA}:role/cnesdata-prod-application"
ACEITOS = ("aceita_operacional_do_produtor", "aceita_bootstrap_do_produtor")


def _cabecalho() -> str:
    texto = 'mock_provider "aws" {}\n'
    for alias in ("observer", "normal", "recovery"):
        nome = f"cnesdata-prod-static-{alias}"
        valores = {"arn": f"arn:aws:iam::{CONTA}:role/{nome}", "id": nome}
        texto += (f"override_resource {{\n target = module.subject.aws_iam_role.static_{alias}[0]"
                  f"\n values = {json.dumps(valores)}\n}}\n")
    return texto


def _com(caminho: tuple[str, ...], valor: object) -> dict:
    caso = deepcopy(ENTRADA)
    destino = caso
    for chave in caminho[:-1]:
        destino = destino[chave]
    destino[caminho[-1]] = valor
    return caso


def _casos() -> dict[str, dict]:
    evidencia = ("application_promotion", "evidence")
    return {
        "aceita_operacional_do_produtor": ENTRADA,
        "aceita_bootstrap_do_produtor": BOOTSTRAP,
        "invalido_fragmento_v4_completo": ENTRADA | {"application_promotion": FRAGMENTO},
        "invalido_chave_extra_no_application": _com(
            ("application_promotion", "lease"), FRAGMENTO["lease"]),
        "invalido_application_sem_evidence": ENTRADA | {
            "application_promotion": {"enabled_until": FRAGMENTO["enabled_until"]}},
        "invalido_kms_por_alias": _com(
            (*evidencia, "kms_key_arn"), f"arn:aws:kms:us-east-2:{CONTA}:alias/evidence"),
        "invalido_evidence_no_bucket_estatico": _com(
            (*evidencia, "bucket_arn"), RENDER["static_web"]["bucket_arn"]),
        "invalido_prefixo_fora_de_lifecycle": _com(
            (*evidencia, "prefix"), "cnesdata/prod/evidence/"),
        "invalido_janela_depois_do_application": ENTRADA | {
            "enabled_until": "2030-01-01T00:00:01Z"},
    }


@pytest.fixture(scope="module", name="observado")
def fixture_observado(tmp_path_factory, prod_root, tofu_context):
    raiz = tmp_path_factory.mktemp("static-promotion-cross-repo")
    shutil.copytree(CENARIO, raiz, dirs_exist_ok=True)
    fonte = raiz / "main.tf"
    origem = "../../../infra/opentofu/modules/runtime-iam"
    modulo = str((prod_root / "../../modules/runtime-iam").resolve())
    fonte.write_text(fonte.read_text().replace(origem, modulo))
    lock = (prod_root / ".terraform.lock.hcl").read_text()
    aws = re.search(r'(?ms)^provider "registry.opentofu.org/hashicorp/aws" \{.*?^\}', lock)
    assert aws is not None
    selecionado = re.sub(r'constraints = ".*?"', 'constraints = "6.54.0"', aws[0])
    (raiz / ".terraform.lock.hcl").write_text(selecionado + "\n")
    casos = _casos()
    diretorio = raiz / "casos"
    diretorio.mkdir()
    suites = suites_isoladas(casos, {"static_web": RENDER["static_web"]}, _cabecalho())
    for nome, texto in suites.items():
        (diretorio / f"{nome}.tftest.hcl").write_text(texto)
    dados = raiz / ".tofu"
    dados.mkdir()
    contexto = tofu_context[0], tofu_context[1] | {"TF_DATA_DIR": str(dados)}
    init = _native_result(
        contexto, raiz, ("init", "-backend=false", "-input=false", "-lockfile=readonly"),
        "cross-init",
    )
    assert init.returncode == 0, init.stdout + init.stderr
    saida = _native_result(
        contexto, raiz, ("test", "-json", "-no-color", "-verbose", "-test-directory=casos"),
        "cross-plan",
    )
    estados, planos, _ = _native_plan_events(saida.stdout)
    diagnosticos = [json.loads(linha) for linha in saida.stdout.splitlines()
                    if json.loads(linha).get("type") == "diagnostic"]
    resultado = {"plans": planos, "statuses": estados, "diagnostics": diagnosticos,
                 "returncode": saida.returncode}
    verificar_cobertura_nativa(resultado, casos)
    return resultado


def test_fixture_registra_origem_e_a_projecao_do_produtor() -> None:
    proveniencia = RENDER["provenance"]
    assert re.fullmatch(r"[0-9a-f]{40}", PRODUTOR)
    assert proveniencia["command"].count(PRODUTOR) == 2
    projecao = {chave: FRAGMENTO[chave] for chave in ("enabled_until", "evidence")}
    for entrada in (ENTRADA, BOOTSTRAP):
        assert entrada["application_promotion"] == projecao
        assert entrada["binding"]["shared_source_sha"] == PRODUTOR
    assert BOOTSTRAP["mode"] == "observer-bootstrap"
    assert ENTRADA["mode"] == "operational"
    assert CONTA == "111122223333"


@pytest.mark.parametrize("caso", ACEITOS)
def test_aceita_os_dois_modos_compostos_pelo_produtor(observado, caso) -> None:
    assert observado["statuses"][caso] == "pass", observado["diagnostics"]


@pytest.mark.parametrize("caso", ACEITOS)
def test_trust_usa_o_principal_da_conta_e_do_prefixo(observado, caso) -> None:
    confiancas = [
        json.loads(item["change"]["after"]["assume_role_policy"])
        for item in observado["plans"][caso]["resource_changes"]
        if item["mode"] == "managed" and item["type"] == "aws_iam_role"
        and item["address"].startswith("module.subject.aws_iam_role.static_")
    ]
    assert confiancas
    for documento in confiancas:
        for declaracao in documento["Statement"]:
            assert declaracao["Principal"] == {"AWS": PRINCIPAL}


@pytest.mark.parametrize("caso", sorted(set(_casos()) - set(ACEITOS)))
def test_recusa_forma_fora_do_contrato_do_produtor(observado, caso) -> None:
    verificar_rejeicao_nativa(observado, caso)
