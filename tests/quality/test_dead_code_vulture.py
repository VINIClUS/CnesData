"""Adapter do vulture: chaves de ratchet, whitelist de framework resolvida por módulo e escopo."""

from __future__ import annotations

import io
import sys
from pathlib import Path

import pytest

from scripts.quality.adapters import vulture as vulture_adapter

_ROOT = Path(__file__).resolve().parents[2]
_WHITELIST_PATH = _ROOT / "quality/vulture_whitelist.py"
_SRC = "packages/pkg/src/pkg"
_APP = "apps/api/src/api"


def _vulture(tmp_path: Path, files: dict[str, str]) -> list[str]:
    for name, source in files.items():
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
    whitelist = vulture_adapter.load_whitelist(_WHITELIST_PATH)
    return vulture_adapter.keys(sorted(files), tmp_path, whitelist)


def test_funcao_nao_usada_vira_chave_com_qualname(tmp_path: Path) -> None:
    files = {f"{_SRC}/m.py": "def usada():\n    return 1\n\n\ndef orfa():\n    return usada()\n"}

    assert _vulture(tmp_path, files) == [f"{_SRC}/m.py::unused-function::orfa"]


def test_metodo_decorado_nao_usado_tem_chave_do_metodo_e_nao_da_classe(tmp_path: Path) -> None:
    source = (
        "class Caixa:\n"
        "    @staticmethod\n"
        "    def estatico():\n"
        "        return 1\n\n"
        "    def simples(self):\n"
        "        return 2\n\n\n"
        "Caixa()\n"
    )

    assert _vulture(tmp_path, {f"{_SRC}/m.py": source}) == [
        f"{_SRC}/m.py::unused-method::Caixa.estatico",
        f"{_SRC}/m.py::unused-method::Caixa.simples",
    ]


_ROTAS = (
    "from fastapi import APIRouter, FastAPI\n"
    "from pydantic import BaseModel, computed_field, field_serializer, field_validator\n"
    "from pydantic import model_serializer\n\n"
    "router = APIRouter()\n"
    "publico = APIRouter()\n\n\n"
    '@router.get("/saude")\n'
    "def saude():\n"
    "    return Corpo(campo=1)\n\n\n"
    '@publico.post("/ativa")\n'
    "def ativa():\n"
    "    return None\n\n\n"
    "def cria():\n"
    "    app = FastAPI()\n\n"
    '    @app.middleware("http")\n'
    "    def mede(pedido):\n"
    "        return pedido\n\n"
    "    return app\n\n\n"
    "class Corpo(BaseModel):\n"
    "    model_config = {}\n"
    "    campo: int\n\n"
    '    @field_validator("campo")\n'
    "    @classmethod\n"
    "    def valida(cls, valor):\n"
    "        return valor if cls else 0\n\n"
    "    @computed_field\n"
    "    @property\n"
    "    def dobro(self) -> int:\n"
    "        return self.campo * 2\n\n"
    '    @field_serializer("campo")\n'
    "    def serializa(self, valor):\n"
    "        return valor if self else 0\n\n"
    "    @model_serializer\n"
    "    def modelo(self):\n"
    "        return {}\n\n\n"
    "cria()\n"
)


def test_rotas_de_qualquer_router_e_ganchos_pydantic_nao_sao_codigo_morto(
    tmp_path: Path,
) -> None:
    assert _vulture(tmp_path, {f"{_APP}/rotas.py": _ROTAS}) == []


def test_decorador_de_objeto_que_nao_vem_de_apirouter_nao_esconde_a_funcao(
    tmp_path: Path,
) -> None:
    source = (
        "class Falso:\n"
        "    def get(self, caminho):\n"
        "        return lambda funcao: funcao if caminho else None\n\n\n"
        "router = Falso()\n\n\n"
        '@router.get("/x")\n'
        "def manipula():\n"
        "    return 1\n"
    )

    assert _vulture(tmp_path, {f"{_APP}/rotas.py": source}) == [
        f"{_APP}/rotas.py::unused-function::manipula"
    ]


def test_subclasse_de_modelo_pydantic_importado_ou_reexportado_tambem_e_modelo(
    tmp_path: Path,
) -> None:
    files = {
        f"{_SRC}/__init__.py": "from pkg.base import Base as Base\n",
        f"{_SRC}/base.py": (
            "from pydantic import BaseModel\n\n\nclass Base(BaseModel):\n    a: int\n"
        ),
        f"{_SRC}/filho.py": (
            "from pkg import Base\n"
            "from . import base\n\n\n"
            "class Filho(Base):\n    b: int\n\n\n"
            "class Neto(base.Base):\n    c: int\n\n\n"
            "class Comum:\n    d = 0\n\n\n"
            "Filho(a=1, b=2)\nNeto(a=1, c=2)\nComum()\n"
        ),
    }

    assert _vulture(tmp_path, files) == [f"{_SRC}/filho.py::unused-variable::Comum.d"]


def test_classe_homonima_de_modelo_pydantic_em_outro_modulo_nao_esconde_atributos(
    tmp_path: Path,
) -> None:
    files = {
        f"{_SRC}/modelo.py": (
            "from pydantic import BaseModel\n\n\nclass Resposta(BaseModel):\n    campo: int\n"
        ),
        f"{_SRC}/comum.py": (
            "class Resposta:\n    sobra = 0\n\n\n"
            "class Filha(Resposta):\n    extra = 0\n\n\n"
            "Filha()\n"
        ),
    }

    assert _vulture(tmp_path, files) == [
        f"{_SRC}/comum.py::unused-variable::Filha.extra",
        f"{_SRC}/comum.py::unused-variable::Resposta.sobra",
    ]


_REGISTROS = (
    "import dataclasses\n"
    "from dataclasses import dataclass\n"
    "from enum import Enum, StrEnum\n\n"
    "import pandera as pa\n\n\n"
    "@dataclass(frozen=True)\n"
    "class Lead:\n    nome: str\n\n\n"
    "@dataclasses.dataclass\n"
    "class Pedido:\n    total: int = 0\n\n\n"
    'class Cor(StrEnum):\n    AZUL = "azul"\n\n\n'
    "class Base(Enum):\n    pass\n\n\n"
    "class Nivel(Base):\n    ALTO = 1\n\n\n"
    "class Contrato(pa.DataFrameModel):\n"
    "    CNES: str\n\n"
    "    class Config:\n"
    "        strict = True\n\n\n"
    "class Comum:\n    sobra = 0\n\n\n"
    'Lead("a"), Pedido(), Cor, Nivel, Contrato, Comum()\n'
)


def test_campo_de_dataclass_enum_e_dataframemodel_e_lido_por_valor_e_sai_do_gate(
    tmp_path: Path,
) -> None:
    assert _vulture(tmp_path, {f"{_SRC}/registros.py": _REGISTROS}) == [
        f"{_SRC}/registros.py::unused-class::Contrato.Config",
        f"{_SRC}/registros.py::unused-variable::Comum.sobra",
        f"{_SRC}/registros.py::unused-variable::Contrato.Config.strict",
    ]


_PORTA = (
    "from typing import Protocol, runtime_checkable\n\n\n"
    "@runtime_checkable\n"
    "class Porta(Protocol):\n"
    "    limite: int\n\n"
    "    def grava(self, *, Chave: str) -> None: ...\n\n\n"
    "class PortaSolta(Protocol):\n"
    "    def le(self) -> int: ...\n\n\n"
    "def usa(porta: Porta) -> Porta:\n"
    "    return porta\n\n\n"
    "usa(None)\n"
)


def test_membros_de_protocol_sao_ignorados_mas_protocol_sem_uso_e_morto(tmp_path: Path) -> None:
    assert _vulture(tmp_path, {f"{_SRC}/porta.py": _PORTA}) == [
        f"{_SRC}/porta.py::unused-class::PortaSolta"
    ]


def test_uso_em_deploy_e_scripts_conta_mas_so_codigo_de_src_vira_chave(tmp_path: Path) -> None:
    files = {
        f"{_SRC}/release.py": (
            'S3_BUCKET = "b"\nESQUECIDA = 1\n\n\n'
            "def planeja():\n    return 1\n\n\n"
            "def esquecida():\n    return 2\n"
        ),
        "deploy/publica.py": (
            "from pkg.release import planeja\n\n\ndef orfa_do_deploy():\n    return planeja()\n"
        ),
        "scripts/compara.py": "from pkg import release\n\nprint(release.S3_BUCKET)\n",
    }

    assert _vulture(tmp_path, files) == [
        f"{_SRC}/release.py::unused-function::esquecida",
        f"{_SRC}/release.py::unused-variable::ESQUECIDA",
    ]


def test_noqa_nao_esconde_codigo_morto_e_vira_chave_suppressed(tmp_path: Path) -> None:
    source = (
        "def morta_com_noqa():  # noqa\n    return 1\n\n\n"
        "def morta_com_codigo():  # noqa: V103 comentario segue\n    return 2\n\n\n"
        "def morta_com_outro_codigo():  # noqa: E501\n    return 3\n"
    )

    assert _vulture(tmp_path, {f"{_SRC}/m.py": source}) == [
        f"{_SRC}/m.py::suppressed-unused-function::morta_com_codigo",
        f"{_SRC}/m.py::suppressed-unused-function::morta_com_noqa",
        f"{_SRC}/m.py::unused-function::morta_com_outro_codigo",
    ]


def test_import_usado_so_em_string_de_cast_ou_anotacao_nao_e_morto(tmp_path: Path) -> None:
    source = (
        "from typing import TYPE_CHECKING, cast\n\n"
        "if TYPE_CHECKING:\n"
        "    from x import Cliente, Tipo, Sobra\n\n\n"
        'def usa(valor: "Tipo") -> object:\n'
        '    return cast("Cliente[int]", valor)\n\n\n'
        "usa(1)\n"
    )

    assert _vulture(tmp_path, {f"{_SRC}/m.py": source}) == [f"{_SRC}/m.py::unused-import::Sobra"]


def test_string_de_tipo_solta_nao_conta_como_uso(tmp_path: Path) -> None:
    files = {
        f"{_SRC}/a.py": "def Tipo():\n    return 1\n",
        f"{_SRC}/b.py": (
            "from typing import TYPE_CHECKING, Protocol, cast\n\n"
            "if TYPE_CHECKING:\n"
            "    from x import Outro\n\n"
            "    class Forma(Protocol):\n"
            "        pass\n\n\n"
            "def usa(valor):\n"
            '    return cast("Tipo", cast("Forma", valor))\n\n\n'
            "usa(1)\n"
        ),
    }

    assert _vulture(tmp_path, files) == [
        f"{_SRC}/a.py::unused-function::Tipo",
        f"{_SRC}/b.py::unused-import::Outro",
    ]


def test_nome_ligado_em_string_de_tipo_vale_como_uso_global_como_no_vulture(
    tmp_path: Path,
) -> None:
    files = {
        f"{_SRC}/limites.py": "class Limit:\n    pass\n\n\nclass Controle:\n    pass\n",
        f"{_SRC}/uso.py": (
            "from typing import cast\n\n"
            "from limits import Limit\n\n\n"
            "def converte(valor):\n"
            '    return cast("Limit", valor)\n\n\n'
            "converte(1)\n"
        ),
    }

    assert _vulture(tmp_path, files) == [f"{_SRC}/limites.py::unused-class::Controle"]


def test_gancho_de_runtime_da_whitelist_e_ignorado(tmp_path: Path) -> None:
    source = "def __getattr__(nome):\n    return nome\n\n\ndef outra():\n    return 2\n"

    assert _vulture(tmp_path, {f"{_APP}/app.py": source}) == [
        f"{_APP}/app.py::unused-function::outra"
    ]


def test_codigo_inalcancavel_usa_o_escopo_como_simbolo(tmp_path: Path) -> None:
    source = "def f():\n    return 1\n    print(2)\n\n\nf()\n"

    assert _vulture(tmp_path, {f"{_SRC}/m.py": source}) == [f"{_SRC}/m.py::unreachable-code::f"]


def test_whitelist_versionada_e_exatamente_a_aprovada() -> None:
    assert vulture_adapter.load_whitelist(_WHITELIST_PATH) == vulture_adapter.Whitelist(
        framework_decorators=(
            "@computed_field",
            "@field_serializer",
            "@field_validator",
            "@model_serializer",
            "@model_validator",
        ),
        route_factories=("fastapi.APIRouter", "fastapi.FastAPI"),
        protocol_bases=("typing.Protocol",),
        field_class_bases=(
            "enum.Enum",
            "enum.StrEnum",
            "pandera.DataFrameModel",
            "pydantic.BaseModel",
        ),
        field_class_decorators=("dataclasses.dataclass",),
        runtime_hooks=("__getattr__",),
    )


def test_whitelist_sem_chave_obrigatoria_e_erro_de_configuracao(tmp_path: Path) -> None:
    path = tmp_path / "whitelist.py"
    path.write_text('PROTOCOL_BASES = ("typing.Protocol",)\n', encoding="utf-8")

    with pytest.raises(ValueError, match="vulture_whitelist_invalid"):
        vulture_adapter.load_whitelist(path)


def _main(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, files: dict[str, str]
) -> tuple[int, str]:
    for name, source in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(source, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    stdin = io.TextIOWrapper(io.BytesIO("\0".join(files).encode()), encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", stdin)
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)
    rc = vulture_adapter.main([str(_WHITELIST_PATH)])
    return rc, out.getvalue()


def test_main_le_caminhos_nul_e_emite_chaves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rc, output = _main(monkeypatch, tmp_path, {f"{_SRC}/m.py": "def orfa_main():\n    pass\n"})

    assert (rc, output) == (0, f"{_SRC}/m.py::unused-function::orfa_main\n")


def test_main_falha_com_rc_2_em_arquivo_que_nao_compila(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rc, output = _main(monkeypatch, tmp_path, {"scripts/quebrado.py": "def (:\n"})

    assert (rc, output) == (2, "")
