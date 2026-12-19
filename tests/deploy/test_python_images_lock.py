"""Imagens Python instalam só as dependências de runtime pinadas no uv.lock."""

from __future__ import annotations

import re
import shlex
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
APPS = {"central_api": "central-api", "data_processor": "data-processor"}
REQUIREMENTS = ("-r", "--requirements", "--requirement")
_FROM = re.compile(r"FROM\s+(\S+)(?:\s+AS\s+(\S+))?", re.IGNORECASE)


def _builder(app: str) -> list[list[str]]:
    instructions: list[list[str]] = []
    in_builder = False
    dockerfile = ROOT / "apps" / app / "Dockerfile"
    for line in dockerfile.read_text(encoding="utf-8").replace("\\\n", " ").splitlines():
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        found = _FROM.fullmatch(text)
        if found is not None:
            in_builder = found.group(2) == "builder"
        elif in_builder:
            instructions.append(shlex.split(text))
    return instructions


def _commands(app: str) -> list[list[str]]:
    commands: list[list[str]] = []
    for tokens in _builder(app):
        if tokens[0] != "RUN":
            continue
        current: list[str] = []
        for word in [*tokens[1:], "&&"]:
            if word == "&&":
                commands.append(current)
                current = []
            else:
                current.append(word)
    return commands


def _uv(app: str, *subcommand: str) -> list[list[str]]:
    prefix = ["uv", *subcommand]
    return [command for command in _commands(app) if command[: len(prefix)] == prefix]


def _option(command: list[str], *names: str) -> str | None:
    for index, token in enumerate(command):
        if token in names and index + 1 < len(command):
            return command[index + 1]
        name, _, value = token.partition("=")
        if value and name in names:
            return value
    return None


def _copied(app: str) -> set[str]:
    sources: set[str] = set()
    for tokens in _builder(app):
        if tokens[0] == "COPY":
            sources.update([token for token in tokens[1:] if not token.startswith("--")][:-1])
    return sources


def _exported_file(app: str) -> str | None:
    outputs = [_option(command, "--output-file", "-o") for command in _uv(app, "export")]
    return outputs[0] if len(outputs) == 1 else None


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


@pytest.mark.parametrize("app", sorted(APPS))
def test_builder_copia_o_uv_lock(app: str) -> None:
    assert "uv.lock" in _copied(app)


@pytest.mark.parametrize("app", sorted(APPS))
def test_builder_copia_o_pyproject_de_todo_membro_do_workspace(app: str) -> None:
    copied = _copied(app)

    assert [path for path in _workspace_pyprojects() if not _covers(copied, path)] == []


@pytest.mark.parametrize(("app", "package"), sorted(APPS.items()))
def test_builder_exporta_do_lock_so_o_runtime_de_terceiros_do_app(app: str, package: str) -> None:
    exports = _uv(app, "export")

    assert len(exports) == 1
    assert {"--locked", "--no-dev", "--no-emit-workspace"} <= set(exports[0])
    assert _option(exports[0], "--package") == package
    assert _option(exports[0], "--format") == "requirements-txt"
    assert _exported_file(app) is not None


@pytest.mark.parametrize("app", sorted(APPS))
def test_requisitos_exportados_sao_instalados_com_hashes(app: str) -> None:
    exported = _exported_file(app)
    from_lock = [cmd for cmd in _uv(app, "pip", "install") if _option(cmd, *REQUIREMENTS)]

    assert exported is not None
    assert [(_option(cmd, *REQUIREMENTS), "--require-hashes" in cmd) for cmd in from_lock] == [
        (exported, True)
    ]


@pytest.mark.parametrize("app", sorted(APPS))
def test_wheels_locais_entram_sem_resolver_dependencias(app: str) -> None:
    others = [cmd for cmd in _uv(app, "pip", "install") if not _option(cmd, *REQUIREMENTS)]

    assert others
    assert [cmd for cmd in others if "--no-deps" not in cmd] == []
