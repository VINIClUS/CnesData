"""Imagens Python instalam só as dependências de runtime pinadas no uv.lock."""

from __future__ import annotations

import re
import shlex
import tomllib
from itertools import pairwise
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
APPS = {"central_api": "central-api", "data_processor": "data-processor"}
REQUIREMENTS = ("-r", "--requirements", "--requirement")
SEPARATORS = {"&&", "||", ";", "|", "&"}
UV_PIP_INSTALL = ["uv", "pip", "install"]
LOCAL_WHEELS = ["/wheels/*.whl"]
UV_BOOTSTRAP = re.compile(r"pip install --no-cache-dir --only-binary :all: uv==\d+\.\d+\.\d+")
PIP = re.compile(r"pip(?:3(?:\.\d+)?)?")
_FROM = re.compile(r"FROM\s+(\S+)(?:\s+AS\s+(\S+))?", re.IGNORECASE)
WHEELS_LINE = "uv pip install --system --no-deps /wheels/*.whl"
EXPORT_LINE = "-r /tmp/requirements.txt"
MUTANTS = {
    "M1": (WHEELS_LINE, f"{WHEELS_LINE}\nRUN uv pip install --system --no-deps fastapi==0.168.3"),
    "M2": (WHEELS_LINE, f"{WHEELS_LINE}\nRUN pip install --no-cache-dir --upgrade polars"),
    "M3": (WHEELS_LINE, f"{WHEELS_LINE} && \\\n    uv pip install --system --no-deps cryptography"),
    "M4": (EXPORT_LINE, f"{EXPORT_LINE} ; uv pip install --system polars"),
}


def _dockerfile(app: str) -> str:
    return (ROOT / "apps" / app / "Dockerfile").read_text(encoding="utf-8")


def _builder(text: str) -> list[list[str]]:
    instructions: list[list[str]] = []
    in_builder = False
    for line in text.replace("\\\n", " ").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        found = _FROM.fullmatch(stripped)
        if found is not None:
            in_builder = found.group(2) == "builder"
        elif in_builder:
            lexer = shlex.shlex(stripped, posix=True, punctuation_chars=True)
            lexer.whitespace_split = True
            instructions.append(list(lexer))
    return instructions


def _commands(text: str) -> list[list[str]]:
    commands: list[list[str]] = []
    for words in _builder(text):
        if words[0] != "RUN":
            continue
        current: list[str] = []
        for word in [*words[1:], "&&"]:
            if word in SEPARATORS:
                commands.append(current)
                current = []
            else:
                current.append(word)
    return [command for command in commands if command]


def _option(command: list[str], *names: str) -> str | None:
    for index, word in enumerate(command):
        if word in names and index + 1 < len(command):
            return command[index + 1]
        name, _, value = word.partition("=")
        if value and name in names:
            return value
    return None


def _targets(command: list[str]) -> list[str]:
    words = command[len(UV_PIP_INSTALL) :]
    return [
        word
        for index, word in enumerate(words)
        if not word.startswith("-") and (index == 0 or words[index - 1] not in REQUIREMENTS)
    ]


def _exports(text: str) -> list[list[str]]:
    return [command for command in _commands(text) if command[:2] == ["uv", "export"]]


def _exported_file(text: str) -> str | None:
    outputs = [_option(command, "--output-file", "-o") for command in _exports(text)]
    return outputs[0] if len(outputs) == 1 else None


def _copied_before_export(text: str) -> set[str]:
    sources: set[str] = set()
    for words in _builder(text):
        if words[0] == "RUN" and "export" in words:
            break
        if words[0] == "COPY":
            sources.update([word for word in words[1:] if not word.startswith("--")][:-1])
    return sources


def _workspace_pyprojects() -> list[str]:
    root = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    members = root["tool"]["uv"]["workspace"]["members"]
    found = {
        path.relative_to(ROOT).as_posix()
        for pattern in members
        for path in ROOT.glob(f"{pattern}/pyproject.toml")
    }
    return ["pyproject.toml", *sorted(found)]


def _covers(sources: set[str], path: str) -> bool:
    return any(path == source or path.startswith(source.rstrip("/") + "/") for source in sources)


def _is_install(command: list[str]) -> bool:
    return any(PIP.fullmatch(word) and after == "install" for word, after in pairwise(command))


def _allowed(command: list[str], exported: str | None) -> bool:
    if command[: len(UV_PIP_INSTALL)] != UV_PIP_INSTALL:
        return UV_BOOTSTRAP.fullmatch(" ".join(command)) is not None
    requirement = _option(command, *REQUIREMENTS)
    if requirement is not None:
        return requirement == exported and "--require-hashes" in command and not _targets(command)
    return "--no-deps" in command and _targets(command) == LOCAL_WHEELS


def _install_violations(text: str) -> list[str]:
    exported = _exported_file(text)
    return [
        " ".join(command)
        for command in _commands(text)
        if _is_install(command) and not _allowed(command, exported)
    ]


@pytest.mark.parametrize("app", sorted(APPS))
def test_builder_copia_o_uv_lock_antes_do_export(app: str) -> None:
    assert "uv.lock" in _copied_before_export(_dockerfile(app))


@pytest.mark.parametrize("app", sorted(APPS))
def test_builder_copia_o_pyproject_de_todo_membro_antes_do_export(app: str) -> None:
    copied = _copied_before_export(_dockerfile(app))

    assert [path for path in _workspace_pyprojects() if not _covers(copied, path)] == []


@pytest.mark.parametrize(("app", "package"), sorted(APPS.items()))
def test_builder_exporta_do_lock_so_o_runtime_de_terceiros_do_app(app: str, package: str) -> None:
    text = _dockerfile(app)
    exports = _exports(text)

    assert len(exports) == 1
    assert {"--locked", "--no-dev", "--no-emit-workspace"} <= set(exports[0])
    assert _option(exports[0], "--package") == package
    assert _option(exports[0], "--format") == "requirements-txt"
    assert _exported_file(text) is not None


@pytest.mark.parametrize("app", sorted(APPS))
def test_requisitos_exportados_sao_instalados_uma_vez_com_hashes(app: str) -> None:
    text = _dockerfile(app)
    exported = _exported_file(text)
    from_lock = [
        command
        for command in _commands(text)
        if command[: len(UV_PIP_INSTALL)] == UV_PIP_INSTALL and _option(command, *REQUIREMENTS)
    ]

    assert exported is not None
    assert [(_option(cmd, *REQUIREMENTS), "--require-hashes" in cmd) for cmd in from_lock] == [
        (exported, True)
    ]


@pytest.mark.parametrize("app", sorted(APPS))
def test_wheels_locais_entram_sem_resolver_dependencias(app: str) -> None:
    wheels = [
        command
        for command in _commands(_dockerfile(app))
        if command[: len(UV_PIP_INSTALL)] == UV_PIP_INSTALL and _targets(command) == LOCAL_WHEELS
    ]

    assert wheels
    assert [command for command in wheels if "--no-deps" not in command] == []


@pytest.mark.parametrize("app", sorted(APPS))
def test_builder_so_instala_o_lock_os_wheels_locais_e_o_uv_pinado(app: str) -> None:
    assert _install_violations(_dockerfile(app)) == []


@pytest.mark.parametrize("mutant", sorted(MUTANTS))
def test_instalacao_fora_do_lock_e_reprovada(mutant: str) -> None:
    text = _dockerfile("central_api")
    original, mutated = MUTANTS[mutant]

    assert text.count(original) == 1
    assert _install_violations(text.replace(original, mutated, 1)) != []


def test_builder_do_data_processor_compila_bytecode_antes_de_instalar() -> None:
    builder = _builder(_dockerfile("data_processor"))
    installs = [
        index
        for index, words in enumerate(builder)
        if words[0] == "RUN" and "uv pip install" in " ".join(words)
    ]

    assert installs
    assert ["ENV", "UV_COMPILE_BYTECODE=1"] in builder[: installs[0]]
