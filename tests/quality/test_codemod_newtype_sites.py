"""Codemod por diagnóstico do pyright: envolve só o literal apontado, só em testes."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from scripts.codemods.newtype_annotations import main
from scripts.codemods.pyright_literal_sites import LiteralSite, sites_from_pyright, wrap_sites

if TYPE_CHECKING:
    from pathlib import Path

_MODULE = "cnes_domain.kernel.types"


def _diag(file: str, span: tuple[int, int, int], message: str) -> dict[str, Any]:
    line, start, end = span
    return {
        "file": file,
        "severity": "error",
        "message": message,
        "range": {
            "start": {"line": line, "character": start},
            "end": {"line": line, "character": end},
        },
    }


def _arg(source: str, target: str) -> str:
    return (
        f'Argument of type "{source}" cannot be assigned to parameter "tenant_id" of type '
        f'"{target}" in function "f"\n  "{source}" is not assignable to "{target}"'
    )


def test_extrai_sitios_de_literal_para_o_tipo_mapeado() -> None:
    report = {
        "generalDiagnostics": [
            _diag("/r/tests/a.py", (2, 4, 12), _arg("Literal['354130']", "TenantId")),
            _diag("/r/tests/a.py", (5, 0, 6), _arg("LiteralString", "TenantId")),
            _diag(
                "/r/tests/b.py",
                (0, 30, 38),
                "Expression of type \"Literal['x']\" cannot be assigned to parameter of type "
                '"TenantId"',
            ),
            _diag("/r/tests/a.py", (7, 0, 3), _arg("str", "TenantId")),
            _diag("/r/tests/a.py", (8, 0, 3), _arg("Literal['x']", "CnesCode")),
            _diag("/r/tests/a.py", (9, 0, 3), "Import could not be resolved"),
        ]
    }
    sites = sites_from_pyright(report, frozenset({"TenantId"}))
    assert sites == {
        "/r/tests/a.py": [
            LiteralSite(3, 4, 3, 12, "TenantId"),
            LiteralSite(6, 0, 6, 6, "TenantId"),
        ],
        "/r/tests/b.py": [LiteralSite(1, 30, 1, 38, "TenantId")],
    }


def test_envolve_literal_posicional_default_e_concatenado() -> None:
    source = (
        'x = f("354130", "outro")\n'
        'def g(tenant_id: TenantId = "354130") -> None: ...\n'
        'y = f("prod-" + "z" * 2)\n'
    )
    sites = [
        LiteralSite(1, 6, 1, 14, "TenantId"),
        LiteralSite(2, 28, 2, 36, "TenantId"),
        LiteralSite(3, 6, 3, 23, "TenantId"),
    ]
    out = wrap_sites(source, sites, _MODULE)
    assert out.startswith("from cnes_domain.kernel.types import TenantId\n")
    assert 'x = f(TenantId("354130"), "outro")' in out
    assert 'tenant_id: TenantId = TenantId("354130")' in out
    assert 'y = f(TenantId("prod-" + "z" * 2))' in out


def test_nao_envolve_uso_de_nome_sem_constante_nem_sitio_sem_no() -> None:
    source = "def g(TENANT: str) -> None:\n    f(TENANT)\n"
    sites = [LiteralSite(2, 6, 2, 12, "TenantId"), LiteralSite(9, 0, 9, 3, "TenantId")]
    assert wrap_sites(source, sites, _MODULE) == source


def test_cli_aplica_relatorio_pyright_somente_sob_tests(tmp_path: Path) -> None:
    body = 'x = f("354130")\n'
    in_tests = tmp_path / "tests" / "test_x.py"
    in_src = tmp_path / "src" / "x.py"
    for path in (in_tests, in_src):
        path.parent.mkdir(parents=True)
        path.write_text(body, encoding="utf-8")
    message = _arg("Literal['354130']", "TenantId")
    report = {
        "generalDiagnostics": [
            _diag(str(in_tests), (0, 6, 14), message),
            _diag(str(in_src), (0, 6, 14), message),
        ]
    }
    report_path = tmp_path / "pyright.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    assert main(["--pyright-json", str(report_path), str(tmp_path)]) == 0
    assert 'x = f(TenantId("354130"))' in in_tests.read_text(encoding="utf-8")
    assert in_src.read_text(encoding="utf-8") == body
    assert main(["--check", "--pyright-json", str(report_path), str(tmp_path / "src")]) == 0


def test_extrai_sitio_de_default_opcional() -> None:
    message = (
        "Expression of type \"Literal['354130']\" cannot be assigned to parameter of type "
        '"TenantId | None"'
    )
    report = {"generalDiagnostics": [_diag("/r/tests/a.py", (0, 10, 18), message)]}
    assert sites_from_pyright(report, frozenset({"TenantId"})) == {
        "/r/tests/a.py": [LiteralSite(1, 10, 1, 18, "TenantId")]
    }


def test_nome_apontado_envolve_a_constante_de_modulo_do_mesmo_arquivo() -> None:
    source = (
        'NEW = "tenant-new"\n'
        'CANARY = "prod-" + "a" * 2\n'
        "LIMITE: int = 3\n"
        "x = f(NEW, CANARY, LIMITE)\n"
        "def g() -> None:\n"
        '    NEW = "local"\n'
    )
    sites = [
        LiteralSite(4, 6, 4, 9, "TenantId"),
        LiteralSite(4, 11, 4, 17, "TenantId"),
        LiteralSite(4, 19, 4, 25, "TenantId"),
    ]
    out = wrap_sites(source, sites, _MODULE)
    assert 'NEW = TenantId("tenant-new")' in out
    assert 'CANARY = TenantId("prod-" + "a" * 2)' in out
    assert "LIMITE: int = 3\n" in out
    assert "x = f(NEW, CANARY, LIMITE)" in out
    assert '    NEW = "local"' in out
    assert wrap_sites(out, sites, _MODULE).count("TenantId(") == out.count("TenantId(")
