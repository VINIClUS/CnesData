"""Calibração Python: abstrato, concreto, dados, superfície, statements, complexidade e mixins."""

from __future__ import annotations

from textwrap import dedent

import pytest

from scripts.quality.fitness.metrics import Graph, Units
from scripts.quality.fitness.python import (
    components,
    declared_namespaces,
    measure_modules,
    missing_packages,
    mixins,
    with_packages,
)

_MOD = "packages/x/src/x/mod.py"


def _units(source: str, **others: str) -> Units:
    sources = {_MOD: dedent(source), **{path: dedent(text) for path, text in others.items()}}
    return measure_modules(sources)[_MOD].units


@pytest.mark.parametrize(
    "source",
    [
        "from typing import Protocol\nclass Porta(Protocol):\n    def ler(self) -> int: ...\n",
        "from abc import ABC\nclass Base(ABC):\n    pass\n",
        "import abc\nclass Base(metaclass=abc.ABCMeta):\n    pass\n",
        "from abc import abstractmethod\nclass B:\n    @abstractmethod\n    def f(self): pass\n",
        'class Stub:\n    def f(self):\n        """Doc."""\n        ...\n',
        "class Stub:\n    def f(self):\n        raise NotImplementedError\n",
    ],
    ids=["protocol", "abc", "abcmeta", "abstractmethod", "ellipsis", "not-implemented"],
)
def test_classe_abstrata(source: str) -> None:
    assert _units(source).abstract == 1


def test_classe_com_metodo_pass_e_concreta() -> None:
    assert _units("class Nulo:\n    def f(self):\n        pass\n").concrete == 1


@pytest.mark.parametrize(
    "source",
    [
        "from pydantic import BaseModel\nclass M(BaseModel):\n    a: int\n",
        "from dataclasses import dataclass\n@dataclass\nclass D:\n    a: int\n",
        "from enum import StrEnum\nclass E(StrEnum):\n    A = 'a'\n",
        "class FalhaError(Exception):\n    pass\n",
        "from typing import TypedDict\nclass T(TypedDict):\n    a: int\n",
    ],
    ids=["pydantic", "dataclass", "strenum", "exception", "typeddict"],
)
def test_classe_de_dados_fica_fora_de_a(source: str) -> None:
    assert _units(source) == Units(data=1)


def test_dado_herdado_de_base_do_projeto_continua_dado() -> None:
    base = "from pydantic import BaseModel\nclass Base(BaseModel):\n    a: int\n"

    found = _units(
        "from x.base import Base\nclass Filho(Base):\n    b: int\n",
        **{"packages/x/src/x/base.py": base},
    )

    assert found == Units(data=1)


def test_dataclass_com_metodo_publico_e_concreta_e_entra_na_superficie() -> None:
    source = """
        from dataclasses import dataclass
        @dataclass
        class Conta:
            saldo: int
            def debitar(self, valor: int, motivo: str) -> int:
                return self.saldo - valor
    """

    assert _units(source) == Units(concrete=1, surface=4, statements=1)


def test_funcao_publica_e_concreta_e_privada_so_conta_statements() -> None:
    source = '''
        def publica(a, b, *args, **kwargs):
            """Doc."""
            x = a
            return _privada(x)
        def _privada(x):
            return x
    '''

    assert _units(source) == Units(concrete=1, surface=3, statements=3)


def test_superficie_de_classe_concreta_inclui_construtor_e_metodos_publicos() -> None:
    source = """
        class Servico:
            def __init__(self, a, b):
                self.a = a
            def rodar(self, n):
                return n
            def _interno(self):
                return 1
            @staticmethod
            def criar(cfg):
                return cfg
    """

    assert _units(source) == Units(concrete=1, surface=7, statements=4)


def test_modulo_privado_nao_tem_unidades_mas_tem_statements() -> None:
    found = measure_modules({"packages/x/src/x/_apoio.py": "def ajuda():\n    return 1\n"})

    assert found["packages/x/src/x/_apoio.py"].units == Units(statements=1)


def test_newtype_e_alias_de_tipo_nao_sao_unidades() -> None:
    source = """
        from typing import NewType, TypeAlias
        TenantId = NewType("TenantId", str)
        Ids: TypeAlias = list[str]
        type Mapa = dict[str, int]
    """

    assert _units(source) == Units()


def test_nome_do_modulo_e_pacote_vem_do_caminho_em_src() -> None:
    found = measure_modules(
        {"packages/x/src/x/__init__.py": "", "packages/x/src/x/sub/mod.py": "", _MOD: ""}
    )

    assert {(f.module, f.package) for f in found.values()} == {
        ("x", True),
        ("x.sub.mod", False),
        ("x.mod", False),
    }


def test_complexidade_soma_funcoes_e_pontos_de_decisao() -> None:
    source = """
        def f(a, b):
            if a and b:
                return [x for x in a if x]
            for i in b:
                try:
                    pass
                except ValueError:
                    pass
            return 1 if a else 2
        class C:
            def g(self):
                while True:
                    break
    """

    assert measure_modules({_MOD: dedent(source)})[_MOD].complexity == 10


def test_mixins_contam_bases_concretas_do_projeto() -> None:
    sources = {
        "packages/x/src/x/partes.py": dedent("""
            from typing import Protocol
            class Porta(Protocol):
                def f(self) -> int: ...
            class LerMixin:
                def ler(self):
                    return 1
            class GravarMixin:
                def gravar(self):
                    return 2
        """),
        _MOD: dedent("""
            from x.partes import GravarMixin, LerMixin, Porta
            class Composto(LerMixin, GravarMixin, Porta):
                pass
            class Simples(LerMixin):
                pass
        """),
    }

    found = mixins(sources)

    assert [(m.path, m.qualname, m.bases) for m in found] == [
        (_MOD, "Composto", ("LerMixin", "GravarMixin"))
    ]


def test_diretorio_de_src_sem_init_e_acusado_porque_fica_fora_do_grafo() -> None:
    paths = [
        "packages/x/src/x/__init__.py",
        "packages/x/src/x/mod.py",
        "packages/x/src/x/ok/__init__.py",
        "packages/x/src/x/ok/a.py",
        "packages/x/src/x/solto/b.py",
        "packages/x/src/x/solto/fundo/__init__.py",
        "packages/x/src/x/solto/fundo/c.py",
        "packages/y/src/y/d.py",
        "scripts/sem_src.py",
    ]

    assert missing_packages(paths) == [
        "packages/x/src/x/solto",
        "packages/y/src/y",
    ]


def test_lista_de_namespaces_le_diretorio_e_motivo_e_ignora_comentario() -> None:
    text = "# cabeçalho\n\npackages/x/src/x/solto  exigido por tests/p.py\n"

    assert declared_namespaces(text) == {"packages/x/src/x/solto": "exigido por tests/p.py"}


def test_entrada_de_namespace_sem_motivo_e_recusada_com_a_linha() -> None:
    with pytest.raises(ValueError, match=r"^line=2$"):
        declared_namespaces("# cabeçalho\npackages/x/src/x/solto\n")


def test_namespace_declarado_vira_raiz_do_grimp_pacote_e_componente() -> None:
    sources = {
        "packages/x/src/x/__init__.py": "",
        "packages/x/src/x/solto/b.py": "def f():\n    return 1\n",
    }
    modules = measure_modules(sources)
    namespaces = {"x.solto": "packages/x/src/x/solto"}

    roots, packages = with_packages(modules, namespaces)
    found = components(modules, Graph(packages, frozenset()), namespaces)

    assert roots == ["x", "x.solto"]
    assert packages == {"x", "x.solto"}
    assert [(c.name, c.path, c.units.concrete) for c in found] == [
        ("x", "packages/x/src/x", 0),
        ("x.solto", "packages/x/src/x/solto", 1),
    ]
