"""Adapter do import-linter: contrato quebrado vira chave de ratchet por import."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest
from importlinter.api import read_configuration
from importlinter.domain.contract import ContractCheck

from scripts.quality.adapters.import_linter import AdapterError, contract_keys, main
from scripts.quality.ratchet import main as ratchet_main
from scripts.quality.ratchet import parse_violations

_ROOT = Path(__file__).resolve().parents[2]
_BLOQUEANTE = "dominio-sem-infra"
_CONFIG = """
[importlinter]
root_packages =
    qlt_contratos
    qlt_dominio
    qlt_infra
    qlt_app_a
    qlt_app_b
include_external_packages = True

[importlinter:contract:dominio-sem-infra]
name = dominio sem infra nem HTTP
type = forbidden
source_modules = qlt_dominio
forbidden_modules =
    qlt_infra
    httpx

[importlinter:contract:camadas]
name = camadas
type = layers
layers =
    qlt_app_a : qlt_app_b
    qlt_infra
    qlt_dominio
    qlt_contratos

[importlinter:contract:apps-independentes]
name = apps independentes
type = independence
modules =
    qlt_app_a
    qlt_app_b

[importlinter:contract:contratos-sem-interno]
name = contratos sem dependencia interna
type = forbidden
source_modules = qlt_contratos
forbidden_modules =
    qlt_dominio
    qlt_infra
    qlt_app_a
    qlt_app_b
"""
_MODULOS = {
    "qlt_contratos/modelos.py": "",
    "qlt_contratos/ponte.py": "",
    "qlt_dominio/regras.py": "from qlt_contratos import modelos\n",
    "qlt_infra/adaptador.py": "from qlt_dominio import regras\n",
    "qlt_app_a/main.py": "from qlt_infra import adaptador\n",
    "qlt_app_b/main.py": "from qlt_dominio import regras\n",
}


def _projeto(raiz: Path, extras: dict[str, str] | None = None, config: str = _CONFIG) -> None:
    for pacote in ("qlt_contratos", "qlt_dominio", "qlt_infra", "qlt_app_a", "qlt_app_b"):
        (raiz / pacote).mkdir(parents=True, exist_ok=True)
        (raiz / pacote / "__init__.py").write_text("", encoding="utf-8")
    for caminho, codigo in {**_MODULOS, **(extras or {})}.items():
        (raiz / caminho).write_text(textwrap.dedent(codigo), encoding="utf-8")
    (raiz / ".importlinter").write_text(config, encoding="utf-8")


@pytest.fixture
def projeto(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _chaves(
    projeto: Path,
    capsys: pytest.CaptureFixture[str],
    extras: dict[str, str] | None = None,
    *argv: str,
) -> list[str]:
    _projeto(projeto, extras)
    assert main(["--config", str(projeto / ".importlinter"), *argv]) == 0
    return capsys.readouterr().out.splitlines()


def test_grafo_que_respeita_os_contratos_nao_gera_chaves(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _chaves(projeto, capsys) == []


def test_dominio_importando_infra_gera_chave_de_camada_no_arquivo_do_importador(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    extras = {"qlt_dominio/regras.py": "from qlt_infra import adaptador\n"}

    chaves = _chaves(projeto, capsys, extras, "--exclude", _BLOQUEANTE)

    assert chaves == ["qlt_dominio/regras.py::camadas::qlt_dominio.regras->qlt_infra.adaptador"]


def test_app_importando_outro_app_gera_chave_de_independencia(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    extras = {"qlt_app_b/main.py": "from qlt_app_a import main\n"}

    chaves = _chaves(projeto, capsys, extras)

    assert chaves == [
        "qlt_app_b/main.py::apps-independentes::qlt_app_b.main->qlt_app_a.main",
    ]


def test_contratos_importando_dominio_quebra_camada_e_proibicao_de_dependencia_interna(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    extras = {"qlt_contratos/__init__.py": "from qlt_dominio import regras\n"}

    chaves = _chaves(projeto, capsys, extras)

    assert chaves == [
        "qlt_contratos/__init__.py::camadas::qlt_contratos->qlt_dominio.regras",
        "qlt_contratos/__init__.py::contratos-sem-interno::qlt_contratos->qlt_dominio.regras",
    ]


def test_import_indireto_gera_chave_do_modulo_de_origem_ate_o_proibido(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    extras = {
        "qlt_dominio/regras.py": "from qlt_contratos import ponte\n",
        "qlt_contratos/ponte.py": "import httpx\n",
    }

    chaves = _chaves(projeto, capsys, extras)

    assert chaves == ["qlt_dominio/regras.py::dominio-sem-infra::qlt_dominio.regras->httpx"]


def test_contrato_excluido_nao_entra_na_saida(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    extras = {"qlt_dominio/regras.py": "import httpx\n"}

    assert _chaves(projeto, capsys, extras) == [
        "qlt_dominio/regras.py::dominio-sem-infra::qlt_dominio.regras->httpx"
    ]
    assert _chaves(projeto, capsys, extras, "--exclude", _BLOQUEANTE) == []


def test_chaves_nao_tem_numero_de_linha_e_sao_aceitas_pelo_ratchet(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    extras = {"qlt_app_b/main.py": "\n\n\nfrom qlt_app_a import main\nimport qlt_app_a\n"}

    chaves = _chaves(projeto, capsys, extras)

    assert parse_violations("\n".join(chaves)) == {
        "qlt_app_b/main.py::apps-independentes::qlt_app_b.main->qlt_app_a": 1,
        "qlt_app_b/main.py::apps-independentes::qlt_app_b.main->qlt_app_a.main": 1,
    }


def _ratchet(projeto: Path, modo: str, chaves: list[str]) -> int:
    atual = projeto / "atual.txt"
    atual.write_text("".join(f"{chave}\n" for chave in chaves), encoding="utf-8")
    return ratchet_main(
        [modo, "--tool", "import-linter", "--current", str(atual), "--baseline-dir", "bl"]
    )


def test_import_proibido_semeado_falha_contra_baseline_vazia(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _ratchet(projeto, "init", _chaves(projeto, capsys)) == 0
    semeado = {"qlt_contratos/modelos.py": "from qlt_infra import adaptador\n"}

    assert _ratchet(projeto, "check", _chaves(projeto, capsys, semeado)) == 1


def test_estado_atual_igual_a_baseline_passa(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    semeado = {"qlt_app_b/main.py": "from qlt_app_a import main\n"}
    assert _ratchet(projeto, "init", _chaves(projeto, capsys, semeado)) == 0

    assert _ratchet(projeto, "check", _chaves(projeto, capsys, semeado)) == 0


def test_violacao_corrigida_sem_encolher_baseline_falha(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    semeado = {"qlt_app_b/main.py": "from qlt_app_a import main\n"}
    assert _ratchet(projeto, "init", _chaves(projeto, capsys, semeado)) == 0

    assert _ratchet(projeto, "check", _chaves(projeto, capsys)) == 1


def test_contrato_excluido_inexistente_falha_como_configuracao(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _projeto(projeto)

    assert main(["--config", ".importlinter", "--exclude", "nao-existe"]) == 2
    assert capsys.readouterr().out == ""


def test_camada_inexistente_falha_como_configuracao_sem_saida_vazia(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _projeto(projeto, config=_CONFIG.replace("    qlt_infra\n    qlt_dominio", "    qlt_x\n"))

    assert main(["--config", ".importlinter"]) == 2
    assert capsys.readouterr().out == ""


def test_opcao_de_contrato_invalida_falha_como_configuracao(
    projeto: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _projeto(projeto, config=_CONFIG.replace("forbidden_modules =\n    qlt_infra", "x =\n"))

    assert main(["--config", ".importlinter"]) == 2
    assert capsys.readouterr().out == ""


def test_contrato_quebrado_sem_import_extraivel_falha_fechado() -> None:
    quebrado = ContractCheck(kept=False, warnings=[], metadata={"invalid_chains": []})

    with pytest.raises(AdapterError, match="broken_contract_without_imports"):
        contract_keys("camadas", quebrado)


def test_contrato_mantido_nao_gera_chaves() -> None:
    assert contract_keys("camadas", ContractCheck(kept=True, warnings=[])) == []


def test_config_real_proibe_infra_drivers_e_http_no_dominio() -> None:
    contratos = read_configuration(str(_ROOT / ".importlinter"))["contracts_options"]
    bloqueante = next(c for c in contratos if c["id"] == _BLOQUEANTE)

    assert bloqueante["type"] == "forbidden"
    assert bloqueante["source_modules"] == ["cnes_domain"]
    assert set(bloqueante["forbidden_modules"]) >= {
        "cnes_infra",
        "boto3",
        "botocore",
        "httpx",
        "fdb",
        "fastapi",
    }
