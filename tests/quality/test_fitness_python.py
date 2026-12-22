"""Nomes de módulo, namespaces declarados e diretórios fora do grafo."""

from __future__ import annotations

import pytest

from scripts.quality.fitness.python import declared_namespaces, missing_packages, module_name


def test_nome_do_modulo_e_pacote_vem_do_caminho_em_src() -> None:
    assert module_name("packages/x/src/x/__init__.py") == ("x", True)
    assert module_name("packages/x/src/x/sub/mod.py") == ("x.sub.mod", False)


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
