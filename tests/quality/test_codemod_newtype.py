"""Codemod NewType: troca anotações `str` por tipo de domínio pelo nome e é idempotente."""

from __future__ import annotations

from textwrap import dedent
from typing import TYPE_CHECKING

import pytest

from scripts.codemods.newtype_annotations import CodemodConfig, main, transform_source

if TYPE_CHECKING:
    from pathlib import Path

_IMPORT = "from cnes_domain.kernel.types import TenantId"
_CONFIG = CodemodConfig(mapping={"tenant_id": "TenantId"})
_WRAP = CodemodConfig(mapping={"tenant_id": "TenantId"}, wrap_literals=True)


def _src(text: str) -> str:
    return dedent(text).lstrip()


def test_troca_anotacao_de_parametro_e_adiciona_import() -> None:
    out = transform_source(_src("def f(tenant_id: str, nome: str) -> None: ...\n"), _CONFIG)
    assert _IMPORT in out
    assert "def f(tenant_id: TenantId, nome: str) -> None" in out


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("tenant_id: str | None", "tenant_id: TenantId | None"),
        ("tenant_id: None | str", "tenant_id: None | TenantId"),
        ("tenant_id: str = 'x'", "tenant_id: TenantId = 'x'"),
    ],
)
def test_troca_str_dentro_de_opcional_e_com_default(before: str, after: str) -> None:
    out = transform_source(f"def f({before}) -> None: ...\n", _CONFIG)
    assert f"def f({after}) -> None" in out


def test_troca_campo_de_classe_e_atributo_de_instancia() -> None:
    source = _src(
        """
        class Job:
            tenant_id: str

            def __init__(self, raw: str) -> None:
                self.tenant_id: str = raw
        """
    )
    out = transform_source(source, _CONFIG)
    assert "    tenant_id: TenantId\n" in out
    assert "self.tenant_id: TenantId = raw" in out


def test_troca_retorno_de_funcao_com_nome_mapeado() -> None:
    source = _src(
        """
        class Job:
            @property
            def tenant_id(self) -> str:
                return self._t

            def nome(self) -> str:
                return "x"
        """
    )
    out = transform_source(source, _CONFIG)
    assert "def tenant_id(self) -> TenantId:" in out
    assert "def nome(self) -> str:" in out


@pytest.mark.parametrize(
    "source",
    [
        "def f(outro: str) -> None: ...\n",
        "def f(tenant_id: int) -> None: ...\n",
        "def f(tenant_id: list[str]) -> None: ...\n",
        "def f(tenant_id) -> None: ...\n",
        "tenant_id = 'x'\n",
    ],
)
def test_nao_altera_nome_ou_anotacao_fora_do_mapa(source: str) -> None:
    assert transform_source(source, _CONFIG) == source


def test_nao_duplica_import_existente() -> None:
    source = f"{_IMPORT}\n\n\ndef f(tenant_id: str) -> None: ...\n"
    out = transform_source(source, _CONFIG)
    assert out.count(_IMPORT) == 1


def test_codemod_e_idempotente() -> None:
    source = _src(
        """
        class Job:
            tenant_id: str | None

        def f(tenant_id: str) -> str:
            return g(tenant_id="354130")
        """
    )
    for config in (_CONFIG, _WRAP):
        once = transform_source(source, config)
        assert once != source
        assert transform_source(once, config) == once


def test_mapa_configuravel_aceita_outros_tipos() -> None:
    config = CodemodConfig(mapping={"cnes": "CnesCode", "tenant_id": "TenantId"})
    out = transform_source("def f(cnes: str, tenant_id: str) -> None: ...\n", config)
    assert "from cnes_domain.kernel.types import CnesCode, TenantId" in out
    assert "def f(cnes: CnesCode, tenant_id: TenantId)" in out


def test_envolve_literal_em_argumento_nomeado_e_atribuicao() -> None:
    source = _src(
        """
        tenant_id = "354130"
        job = Job(tenant_id="354130", nome="x")
        other = Job(tenant_id=f"t-{n}")
        same = Job(tenant_id=tenant_id)
        """
    )
    out = transform_source(source, _WRAP)
    assert 'tenant_id = TenantId("354130")' in out
    assert 'Job(tenant_id=TenantId("354130"), nome="x")' in out
    assert 'Job(tenant_id=TenantId(f"t-{n}"))' in out
    assert "Job(tenant_id=tenant_id)" in out


@pytest.mark.parametrize(
    "source",
    [
        'tenant_id = outro = "354130"\n',
        'dados["tenant_id"] = "354130"\n',
        'job = Job("354130")\n',
    ],
)
def test_nao_envolve_alvo_multiplo_subscrito_ou_posicional(source: str) -> None:
    assert transform_source(source, _WRAP) == source


def test_nao_envolve_literal_sem_opcao_explicita() -> None:
    source = 'job = Job(tenant_id="354130")\n'
    assert transform_source(source, _CONFIG) == source


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_cli_reescreve_arquivos_e_check_detecta_pendencia(tmp_path: Path) -> None:
    target = _write(tmp_path / "pkg" / "mod.py", "def f(tenant_id: str) -> None: ...\n")
    _write(tmp_path / "pkg" / "notes.txt", "tenant_id: str\n")
    vendored = _write(tmp_path / ".venv" / "lib.py", "def f(tenant_id: str) -> None: ...\n")
    assert main(["--check", str(tmp_path)]) == 1
    assert "TenantId" not in target.read_text(encoding="utf-8")
    assert main([str(tmp_path)]) == 0
    assert "tenant_id: TenantId" in target.read_text(encoding="utf-8")
    assert "TenantId" not in vendored.read_text(encoding="utf-8")
    assert main(["--check", str(tmp_path)]) == 0
    assert main(["--check", str(target)]) == 0


def test_cli_envolve_literais_somente_sob_tests(tmp_path: Path) -> None:
    body = 'job = Job(tenant_id="354130")\n'
    in_tests = _write(tmp_path / "tests" / "test_x.py", body)
    in_src = _write(tmp_path / "src" / "x.py", body)
    assert main(["--wrap-literals", "--map", "tenant_id=TenantId", str(tmp_path)]) == 0
    assert 'TenantId("354130")' in in_tests.read_text(encoding="utf-8")
    assert in_src.read_text(encoding="utf-8") == body


def test_cli_exclui_cnes_contracts_por_padrao(tmp_path: Path) -> None:
    body = "def f(tenant_id: str) -> None: ...\n"
    contract = _write(tmp_path / "packages" / "cnes_contracts" / "src" / "m.py", body)
    domain = _write(tmp_path / "packages" / "cnes_domain" / "src" / "m.py", body)
    assert main(["--check", str(contract)]) == 0
    assert main([str(tmp_path / "packages")]) == 0
    assert contract.read_text(encoding="utf-8") == body
    assert "tenant_id: TenantId" in domain.read_text(encoding="utf-8")


def test_cli_rejeita_entrada_de_mapa_malformada(tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        main(["--map", "tenant_id", str(tmp_path)])


def test_envolve_concatenacao_de_string_mas_nao_aritmetica() -> None:
    config = CodemodConfig(mapping={"TENANT": "TenantId"}, wrap_literals=True)
    out = transform_source('TENANT = "prod-" + "a" * 32\n', config)
    assert 'TENANT = TenantId("prod-" + "a" * 32)' in out
    assert transform_source("TENANT = 1 + 2\n", config) == "TENANT = 1 + 2\n"
