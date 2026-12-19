"""Adapters de código morto: vulture (Python), knip (web) e deadcode (Go) em chaves de ratchet."""

from __future__ import annotations

import io
import json
import sys
from pathlib import Path

import pytest

from scripts.quality.adapters import go_deadcode, knip
from scripts.quality.adapters import vulture as vulture_adapter

_ROOT = Path(__file__).resolve().parents[2]
_WHITELIST = vulture_adapter.Whitelist(
    framework_decorators=("@*router.*", "@field_validator"),
    pydantic_bases=("BaseModel",),
    protocol_bases=("Protocol",),
    runtime_hooks=("__getattr__",),
    external_entrypoints=("create_app",),
)


def _vulture(tmp_path: Path, files: dict[str, str]) -> list[str]:
    for name, source in files.items():
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
    return vulture_adapter.keys(sorted(files), tmp_path, _WHITELIST)


def test_funcao_nao_usada_vira_chave_com_qualname(tmp_path: Path) -> None:
    files = {"pkg/src/m.py": "def usada():\n    return 1\n\n\ndef orfa():\n    return usada()\n"}

    assert _vulture(tmp_path, files) == ["pkg/src/m.py::unused-function::orfa"]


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

    assert _vulture(tmp_path, {"pkg/src/m.py": source}) == [
        "pkg/src/m.py::unused-method::Caixa.estatico",
        "pkg/src/m.py::unused-method::Caixa.simples",
    ]


_ROTAS = (
    "from fastapi import APIRouter\n"
    "from pydantic import BaseModel, field_validator\n\n"
    "router = APIRouter()\n"
    "activation_router = APIRouter()\n\n\n"
    '@router.get("/saude")\n'
    "def saude():\n"
    "    return Corpo(campo=1)\n\n\n"
    '@activation_router.post("/ativa")\n'
    "def ativa():\n"
    "    return None\n\n\n"
    "class Corpo(BaseModel):\n"
    "    model_config = {}\n"
    "    campo: int\n\n"
    '    @field_validator("campo")\n'
    "    @classmethod\n"
    "    def valida(cls, valor):\n"
    "        return valor if cls else 0\n"
)


def test_rotas_fastapi_e_campos_e_validadores_pydantic_nao_sao_codigo_morto(
    tmp_path: Path,
) -> None:
    assert _vulture(tmp_path, {"app/src/rotas.py": _ROTAS}) == []


def test_subclasse_de_modelo_pydantic_em_outro_arquivo_tambem_e_modelo(tmp_path: Path) -> None:
    files = {
        "pkg/src/base.py": (
            "from pydantic import BaseModel\n\n\nclass Base(BaseModel):\n    a: int\n"
        ),
        "pkg/src/filho.py": (
            "from pkg.base import Base\n\n\nclass Filho(Base):\n    b: int\n\n\n"
            "class Comum:\n    c: int = 0\n\n\nFilho(a=1, b=2)\nComum()\n"
        ),
    }

    assert _vulture(tmp_path, files) == ["pkg/src/filho.py::unused-variable::Comum.c"]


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
    assert _vulture(tmp_path, {"pkg/src/porta.py": _PORTA}) == [
        "pkg/src/porta.py::unused-class::PortaSolta"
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

    assert _vulture(tmp_path, {"pkg/src/m.py": source}) == ["pkg/src/m.py::unused-import::Sobra"]


def test_string_de_tipo_so_conta_como_uso_do_que_o_proprio_modulo_define(
    tmp_path: Path,
) -> None:
    files = {
        "pkg/src/a.py": "def Tipo():\n    return 1\n",
        "pkg/src/b.py": (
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
        "pkg/src/a.py::unused-function::Tipo",
        "pkg/src/b.py::unused-import::Outro",
    ]


def test_ganchos_de_runtime_e_entrypoints_externos_da_whitelist_sao_ignorados(
    tmp_path: Path,
) -> None:
    source = (
        "def __getattr__(nome):\n    return nome\n\n\n"
        "def create_app():\n    return 1\n\n\n"
        "def outra():\n    return 2\n"
    )

    assert _vulture(tmp_path, {"app/src/app.py": source}) == [
        "app/src/app.py::unused-function::outra"
    ]


def test_codigo_inalcancavel_usa_o_escopo_como_simbolo(tmp_path: Path) -> None:
    source = "def f():\n    return 1\n    print(2)\n\n\nf()\n"

    assert _vulture(tmp_path, {"pkg/src/m.py": source}) == ["pkg/src/m.py::unreachable-code::f"]


def test_whitelist_versionada_e_exatamente_a_aprovada() -> None:
    loaded = vulture_adapter.load_whitelist(_ROOT / "quality/vulture_whitelist.py")

    assert loaded == vulture_adapter.Whitelist(
        framework_decorators=("@*router.*", "@field_validator", "@model_validator"),
        pydantic_bases=("BaseModel",),
        protocol_bases=("Protocol",),
        runtime_hooks=("__getattr__",),
        external_entrypoints=(
            "create_app",
            "describe_release_object",
            "export_all",
            "plan_static_release",
        ),
    )


def test_whitelist_sem_chave_obrigatoria_e_erro_de_configuracao(tmp_path: Path) -> None:
    path = tmp_path / "whitelist.py"
    path.write_text('PROTOCOL_BASES = ("Protocol",)\n', encoding="utf-8")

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
    rc = vulture_adapter.main([str(_ROOT / "quality/vulture_whitelist.py")])
    return rc, out.getvalue()


def test_main_le_caminhos_nul_e_emite_chaves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rc, output = _main(monkeypatch, tmp_path, {"pkg/src/m.py": "def orfa_main():\n    pass\n"})

    assert (rc, output) == (0, "pkg/src/m.py::unused-function::orfa_main\n")


def test_main_falha_com_rc_2_em_arquivo_que_nao_compila(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rc, output = _main(monkeypatch, tmp_path, {"pkg/src/quebrado.py": "def (:\n"})

    assert (rc, output) == (2, "")


def _knip_row(file: str, **issues: list[object]) -> dict[str, object]:
    return {"file": file, "owners": [], "exports": [], "files": [], **issues}


def test_relatorio_do_knip_vira_chaves_com_o_caminho_do_app() -> None:
    report = {
        "issues": [
            _knip_row("src/a.ts", exports=[{"name": "SOBRA", "line": 3, "col": 14}]),
            _knip_row("src/b.ts", files=[{"name": "src/b.ts"}], types=[{"name": "Tipo"}]),
            _knip_row("package.json", dependencies=[{"name": "@radix-ui/react-slot"}]),
            _knip_row("eslint.config.js", unlisted=[{"name": "@eslint/js"}]),
            _knip_row("src/c.ts", duplicates=[[{"name": "a"}, {"name": "b"}]]),
        ],
        "suppressed": [],
    }

    assert knip.keys(json.dumps(report), "apps/web") == [
        "apps/web/eslint.config.js::unlisted::@eslint/js",
        "apps/web/package.json::dependencies::@radix-ui/react-slot",
        "apps/web/src/a.ts::exports::SOBRA",
        "apps/web/src/b.ts::files::file",
        "apps/web/src/b.ts::types::Tipo",
        "apps/web/src/c.ts::duplicates::a+b",
    ]


def test_supressao_do_knip_tambem_vira_chave_para_passar_pelo_ratchet() -> None:
    report = {
        "issues": [],
        "suppressed": [_knip_row("src/a.ts", optionalPeerDependencies=[{"name": "x"}])],
    }

    assert knip.keys(json.dumps(report), "apps/web") == [
        "apps/web/src/a.ts::suppressed-optional-peer-dependencies::x"
    ]


def test_knip_json_versionado_so_restringe_o_projeto_e_ignora_codigo_gerado() -> None:
    config = json.loads((_ROOT / "apps/web_dashboard/knip.json").read_text(encoding="utf-8"))

    package = json.loads((_ROOT / "apps/web_dashboard/package.json").read_text(encoding="utf-8"))

    assert set(config) == {"project", "ignore"}
    assert config["ignore"] == ["src/api/generated.ts"]
    assert package["scripts"]["knip"] == "knip --no-gitignore"


def _deadcode(*funcs: tuple[str, str]) -> str:
    entries = [
        {"Name": name, "Position": {"File": file, "Line": 7, "Col": 6}} for file, name in funcs
    ]
    return json.dumps([{"Name": "p", "Path": "m/p", "Funcs": entries}])


def test_go_morta_so_se_todo_goos_que_compila_o_arquivo_a_reporta(tmp_path: Path) -> None:
    module = tmp_path / "apps/agente"
    linux = (
        _deadcode(("comum.go", "Morta"), ("x_unix.go", "SoUnix")),
        {module / "comum.go", module / "x_unix.go"},
    )
    windows = (
        _deadcode(("comum.go", "Morta"), ("comum.go", "VivaNoLinux"), ("x_windows.go", "SoWin")),
        {module / "comum.go", module / "x_windows.go"},
    )

    assert go_deadcode.keys([linux, windows], module, "apps/agente") == [
        "apps/agente/comum.go::unreachable-func::Morta",
        "apps/agente/x_unix.go::unreachable-func::SoUnix",
        "apps/agente/x_windows.go::unreachable-func::SoWin",
    ]


@pytest.mark.parametrize("payload", ["null", "[]", ""])
def test_go_sem_funcao_morta_nao_gera_chave(tmp_path: Path, payload: str) -> None:
    assert go_deadcode.keys([(payload, {tmp_path / "a.go"})], tmp_path, "apps/agente") == []


def test_go_main_le_pares_json_e_lista_de_arquivos(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = tmp_path / "apps/agente"
    module.mkdir(parents=True)
    (tmp_path / "linux.json").write_text(_deadcode(("a.go", "Morta")), encoding="utf-8")
    (tmp_path / "linux.files").write_text(f"{module / 'a.go'}\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)

    rc = go_deadcode.main(["apps/agente", "linux.json", "linux.files"])

    assert (rc, out.getvalue()) == (0, "apps/agente/a.go::unreachable-func::Morta\n")
