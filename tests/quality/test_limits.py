"""Hard limits do CLAUDE.md aplicados por AST: função, arquivo, parâmetros, aninhamento."""

from __future__ import annotations

import io
import json
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.quality.check_limits import main, symbol_at, violations

_PATH = "apps/x/src/mod.py"


def _function(name: str, body_lines: int, indent: str = "") -> str:
    body = "".join(f"{indent}    x{index} = {index}\n" for index in range(body_lines))
    return f"{indent}def {name}():\n{body}"


def test_funcao_com_corpo_de_50_linhas_passa() -> None:
    assert violations(_PATH, _function("cinquenta", 50)) == []


def test_funcao_com_corpo_de_51_linhas_falha_com_chave_por_qualname() -> None:
    assert violations(_PATH, _function("longa", 51)) == [f"{_PATH}::function-body::longa"]


def test_assinatura_e_decoradores_nao_contam_no_corpo() -> None:
    signature = "@decorador\n@outro\ndef longa(\n    a: int,\n    b: int,\n) -> None:\n"
    body = "".join(f"    x{index} = {index}\n" for index in range(50))

    assert violations(_PATH, signature + body) == []


def test_docstring_conta_como_linha_do_corpo() -> None:
    source = _function("com_doc", 49).replace("():\n", '():\n    """Doc."""\n    """Mais."""\n')

    assert violations(_PATH, source) == [f"{_PATH}::function-body::com_doc"]


def test_metodo_e_funcao_aninhada_usam_qualname_completo() -> None:
    nested = _function("interna", 51, indent="        ")
    source = f"class Classe:\n    def externa(self):\n{nested}        return None\n"

    assert violations(_PATH, source) == [
        *[f"{_PATH}::function-body::Classe.externa"] * 3,
        f"{_PATH}::function-body::Classe.externa.interna",
    ]


def test_chave_de_corpo_se_repete_uma_vez_por_linha_excedente() -> None:
    assert violations(_PATH, _function("longa", 53)) == [f"{_PATH}::function-body::longa"] * 3


def test_arquivo_com_500_linhas_passa() -> None:
    assert violations(_PATH, "x = 1\n" * 500) == []


def test_arquivo_com_501_linhas_falha_com_simbolo_file() -> None:
    assert violations(_PATH, "x = 1\n" * 501) == [f"{_PATH}::file-length::file"]


def test_chave_de_arquivo_se_repete_uma_vez_por_linha_excedente() -> None:
    assert violations(_PATH, "x = 1\n" * 503) == [f"{_PATH}::file-length::file"] * 3


_PARAMETER_CASES = """\
from typing import overload, override
import typing


def quatro(a, b, c, d): ...
def cinco(a, b, c, d, e): ...
def self_fora_de_classe(self, a, b, c, d): ...
def variadicos_nao_contam(a, b, c, d, *args, **kwargs): ...
def keyword_only_conta(a, b, c, d, *, e): ...
def posicional_only_conta(a, b, c, d, e, /): ...
def prefixo_underscore_conta(a, b, c, d, _e): ...


class Classe:
    def metodo(self, a, b, c, d): ...
    def metodo_cinco(self, a, b, c, d, e): ...
    def primeiro_parametro_qualquer(this, a, b, c, d): ...
    @classmethod
    def de_classe(cls, a, b, c, d): ...
    @staticmethod
    def estatico(a, b, c, d, e): ...
    @override
    def sobrescrito(self, a, b, c, d, e): ...
    @typing.overload
    def sobrecarga(self, a, b, c, d, e): ...
    def __new__(cls, a, b, c, d): ...
    if True:
        def condicional(self, a, b, c, d): ...

    def externo(self):
        def interno(self, a, b, c, d): ...
"""


def _parameter_symbols(keys: list[str]) -> set[str]:
    return {key.rsplit("::", 1)[1] for key in keys if "::parameters::" in key}


def test_mais_de_quatro_parametros_falha_e_prefixo_underscore_conta() -> None:
    assert _parameter_symbols(violations(_PATH, _PARAMETER_CASES)) == {
        "cinco",
        "prefixo_underscore_conta",
        "self_fora_de_classe",
        "keyword_only_conta",
        "posicional_only_conta",
        "Classe.metodo_cinco",
        "Classe.estatico",
        "Classe.externo.interno",
    }


def test_contagem_de_parametros_coincide_com_ruff_plr0913(tmp_path: Path) -> None:
    source = tmp_path / "casos.py"
    source.write_text(_PARAMETER_CASES, encoding="utf-8")
    ruff = Path(sys.executable).parent / "ruff"
    command = [str(ruff), "check", "--isolated", "--select", "PLR0913"]
    config = ["--config", "lint.pylint.max-args=4", "--config", 'lint.dummy-variable-rgx="^$"']
    options = [*config, "--output-format", "json", str(source)]
    result = subprocess.run(  # noqa: S603 - ruff do próprio venv
        [*command, *options], capture_output=True, text=True, check=False
    )
    lines = {item["location"]["row"] for item in json.loads(result.stdout)}
    flagged = {
        line.split("def ", 1)[1].split("(", 1)[0]
        for number, line in enumerate(_PARAMETER_CASES.splitlines(), start=1)
        if number in lines
    }

    expected = _parameter_symbols(violations(_PATH, _PARAMETER_CASES))
    assert flagged == {symbol.rsplit(".", 1)[-1] for symbol in expected}


_OVERRIDE_CASES = """\
from typing import override
import typing
import typing_extensions as te
from typing_extensions import override as sobrescreve


@override
def livre(a, b, c, d, e): ...


class Classe:
    @typing.override
    def por_modulo(self, a, b, c, d, e): ...
    @te.override
    def por_alias_de_modulo(self, a, b, c, d, e): ...
    @sobrescreve
    def por_alias(self, a, b, c, d, e): ...
    @algo.override
    def atributo_de_outro_objeto(self, a, b, c, d, e): ...
"""

_LOCAL_OVERRIDE = """\
def override(fn):
    return fn


class Classe:
    @override
    def decorador_local(self, a, b, c, d, e): ...
"""


def test_override_de_typing_so_isenta_metodo() -> None:
    assert _parameter_symbols(violations(_PATH, _OVERRIDE_CASES)) == {
        "livre",
        "Classe.atributo_de_outro_objeto",
    }


def test_decorador_local_chamado_override_nao_isenta() -> None:
    assert _parameter_symbols(violations(_PATH, _LOCAL_OVERRIDE)) == {"Classe.decorador_local"}


def test_chave_de_parametros_se_repete_uma_vez_por_parametro_excedente() -> None:
    source = "class C:\n    def seis(self, a, b, c, d, e, f): ...\n"

    assert violations(_PATH, source) == [f"{_PATH}::parameters::C.seis"] * 2


def _nesting(source: str) -> list[str]:
    return [key for key in violations(_PATH, source) if "::nesting::" in key]


_DEPTH_THREE = """\
def raso(itens):
    for item in itens:
        if item:
            with abrir(item) as recurso:
                usar(recurso)
"""

_DEPTH_FOUR = """\
def fundo(itens):
    for item in itens:
        if item:
            with abrir(item) as recurso:
                while recurso:
                    usar(recurso)
        while item:
            if item:
                with abrir(item):
                    for parte in item:
                        usar(parte)
"""

_ELIF_CHAIN = """\
def classifica(itens):
    for item in itens:
        with abrir(item):
            if item == 1:
                usar(1)
            elif item == 2:
                usar(2)
            elif item == 3:
                usar(3)
            elif item == 4:
                usar(4)
            else:
                usar(5)
"""

_ELSE_IF = """\
def aninha(itens):
    for item in itens:
        with abrir(item):
            if item:
                usar(item)
            else:
                if item is None:
                    usar(None)
"""

_TRY_MATCH = """\
def tenta(item):
    try:
        match item:
            case 1:
                if item:
                    usar(item)
            case _:
                usar(None)
    except ValueError:
        with abrir(item):
            if item:
                usar(item)
    finally:
        fechar(item)
"""

_NESTED_SCOPE = """\
def externa(itens):
    for item in itens:
        if item:
            with abrir(item):
                def interna():
                    if item:
                        usar(item)
"""


def test_aninhamento_de_tres_niveis_passa() -> None:
    assert _nesting(_DEPTH_THREE) == []


def test_aninhamento_conta_so_o_ramo_mais_fundo_da_funcao() -> None:
    assert _nesting(_DEPTH_FOUR) == [f"{_PATH}::nesting::fundo"] * 2


def test_chave_de_aninhamento_se_repete_uma_vez_por_nivel_excedente() -> None:
    deeper = _DEPTH_FOUR.replace(
        "                        usar(parte)\n",
        "                        if parte:\n                            usar(parte)\n",
    )

    assert _nesting(deeper) == [f"{_PATH}::nesting::fundo"] * 3


def test_cadeia_de_elif_nao_conta_como_aninhamento() -> None:
    assert _nesting(_ELIF_CHAIN) == []


def test_if_dentro_de_else_conta_como_aninhamento() -> None:
    assert _nesting(_ELSE_IF) == [f"{_PATH}::nesting::aninha"]


def test_try_e_match_contam_um_nivel_cada() -> None:
    assert _nesting(_TRY_MATCH) == []
    deeper = _TRY_MATCH.replace(
        "    usar(item)\n            case",
        "    for _ in item:\n                        usar(item)\n            case",
    )

    assert _nesting(deeper) == [f"{_PATH}::nesting::tenta"]


def test_funcao_aninhada_reinicia_a_profundidade() -> None:
    assert _nesting(_NESTED_SCOPE) == []


_SYMBOLS = """\
import os


@decorador
class Classe:
    atributo = 1

    def metodo(self):
        def interna():
            return 1
        return interna
"""


@pytest.mark.parametrize(
    ("line", "symbol"),
    [
        (1, "<module>"),
        (4, "<module>"),
        (6, "Classe"),
        (8, "Classe.metodo"),
        (9, "Classe.metodo.interna"),
        (11, "Classe.metodo"),
    ],
)
def test_simbolo_e_o_escopo_mais_interno_que_contem_a_linha(line: int, symbol: str) -> None:
    assert symbol_at(_SYMBOLS, line) == symbol


def test_cli_emite_chaves_ordenadas_dos_arquivos_recebidos(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "b.py").write_text(_function("longa", 51), encoding="utf-8")
    (tmp_path / "a.py").write_text("x = 1\n" * 501, encoding="utf-8")

    assert main(["b.py", "a.py"]) == 0
    assert capsys.readouterr().out == "a.py::file-length::file\nb.py::function-body::longa\n"


def test_cli_sem_argumentos_le_caminhos_separados_por_nul_inclusive_nao_ascii(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "validação.py").write_text(_function("longa", 51), encoding="utf-8")
    (tmp_path / "a b.py").write_text(_function("outra", 51), encoding="utf-8")
    stdin = io.TextIOWrapper(io.BytesIO("validação.py\0a b.py\0".encode()))
    monkeypatch.setattr("sys.stdin", stdin)

    assert main([]) == 0
    assert capsys.readouterr().out == (
        "a b.py::function-body::outra\nvalidação.py::function-body::longa\n"
    )


def test_cli_falha_fechado_em_arquivo_que_nao_compila(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "quebrado.py").write_text("def f(:\n", encoding="utf-8")

    assert main(["quebrado.py"]) == 2
    assert "limits_parse_error path=quebrado.py" in caplog.text


def test_cli_ignora_caminho_listado_mas_removido_da_worktree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "a.py").write_text(_function("longa", 51), encoding="utf-8")

    assert main(["removido.py", "a.py"]) == 0
    assert capsys.readouterr().out == "a.py::function-body::longa\n"
