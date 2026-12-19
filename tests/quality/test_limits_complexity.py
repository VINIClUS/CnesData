"""Complexidade (C901) e print (T20) do ruff convertidos em chaves de ratchet por função."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.quality.adapters.ruff_json import keys

_SOURCE = """\
print("modulo")


class Classe:
    def metodo(self, valor):
        print(valor)
        return valor
"""


def _record(root: Path, code: str | None, row: int, message: str = "mensagem") -> dict[str, object]:
    return {
        "code": code,
        "filename": str(root / "apps/x/mod.py"),
        "location": {"row": row, "column": 1},
        "message": message,
    }


_TOO_COMPLEX = "`metodo` is too complex (11 > 10)"


def _root(tmp_path: Path) -> Path:
    module = tmp_path / "apps/x/mod.py"
    module.parent.mkdir(parents=True)
    module.write_text(_SOURCE, encoding="utf-8")
    return tmp_path


def _lines(records: list[dict[str, object]]) -> str:
    return "".join(f"{json.dumps(record)}\n" for record in records)


def test_chave_usa_caminho_relativo_codigo_e_funcao_envolvente(tmp_path: Path) -> None:
    root = _root(tmp_path)
    complex_method = _record(root, "C901", 5, _TOO_COMPLEX)
    payload = [_record(root, "T201", 6), complex_method, _record(root, "T201", 1)]

    assert keys(_lines(payload), root) == [
        "apps/x/mod.py::C901::Classe.metodo",
        "apps/x/mod.py::T201::<module>",
        "apps/x/mod.py::T201::Classe.metodo",
    ]


def test_saida_vazia_do_ruff_nao_gera_chave(tmp_path: Path) -> None:
    assert keys("", tmp_path) == []


def test_saida_de_varias_invocacoes_do_xargs_e_concatenada(tmp_path: Path) -> None:
    root = _root(tmp_path)
    payload = _lines([_record(root, "T201", 6)]) + "\n" + _lines([_record(root, "T201", 1)])

    assert keys(payload, root) == [
        "apps/x/mod.py::T201::<module>",
        "apps/x/mod.py::T201::Classe.metodo",
    ]


def test_chave_c901_se_repete_uma_vez_por_ponto_de_complexidade_excedente(
    tmp_path: Path,
) -> None:
    root = _root(tmp_path)
    record = _record(root, "C901", 5, "`metodo` is too complex (13 > 10)")

    assert keys(_lines([record]), root) == ["apps/x/mod.py::C901::Classe.metodo"] * 3


def test_c901_sem_complexidade_na_mensagem_falha_fechado(tmp_path: Path) -> None:
    root = _root(tmp_path)

    with pytest.raises(ValueError, match=r"ruff_c901_message path=apps/x/mod\.py"):
        keys(_lines([_record(root, "C901", 5)]), root)


@pytest.mark.parametrize("code", [None, "invalid-syntax"])
def test_erro_de_sintaxe_reportado_pelo_ruff_falha_fechado(
    tmp_path: Path, code: str | None
) -> None:
    root = _root(tmp_path)

    with pytest.raises(ValueError, match=r"ruff_syntax_error path=apps/x/mod\.py"):
        keys(_lines([_record(root, code, 1)]), root)


def _branches(count: int) -> str:
    body = "".join(f"    if x == {index}:\n        return {index}\n" for index in range(count))
    return f"def ramos(x):\n{body}    return -1\n"


def _ruff_keys(tmp_path: Path, source: str) -> list[str]:
    (tmp_path / "alvo.py").write_text(source, encoding="utf-8")
    ruff = Path(sys.executable).parent / "ruff"
    select = ["check", "--isolated", "--select", "C901,T20", "--exit-zero"]
    options = [
        "--config",
        "lint.mccabe.max-complexity=10",
        "--output-format",
        "json-lines",
        "alvo.py",
    ]
    result = subprocess.run(  # noqa: S603 - ruff do próprio venv
        [str(ruff), *select, *options], capture_output=True, text=True, check=True, cwd=tmp_path
    )
    return keys(result.stdout, tmp_path)


def test_complexidade_dez_passa_e_onze_falha(tmp_path: Path) -> None:
    assert _ruff_keys(tmp_path, _branches(9)) == []
    assert _ruff_keys(tmp_path, _branches(10)) == ["alvo.py::C901::ramos"]
    assert _ruff_keys(tmp_path, _branches(12)) == ["alvo.py::C901::ramos"] * 3


def test_print_e_pprint_falham(tmp_path: Path) -> None:
    source = "from pprint import pprint\n\n\ndef mostra(x):\n    print(x)\n    pprint(x)\n"

    assert _ruff_keys(tmp_path, source) == ["alvo.py::T201::mostra", "alvo.py::T203::mostra"]


def test_saida_por_logger_ou_stdout_nao_gera_t20(tmp_path: Path) -> None:
    source = (
        "import logging\nimport sys\n\nlogger = logging.getLogger(__name__)\n\n\n"
        "def mostra(x):\n    logger.info('valor=%s', x)\n    sys.stdout.write(f'{x}\\n')\n"
    )

    assert _ruff_keys(tmp_path, source) == []
