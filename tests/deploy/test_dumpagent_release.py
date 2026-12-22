"""Release do dumpagent: tag, canal, manifesto validado pelo schema e conteúdo do zip."""

from __future__ import annotations

import json
import zipfile
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from deploy.dumpagent.release import (
    DumpagentError,
    ManifestInput,
    build_manifest,
    check_zip,
    is_newer,
    main,
    object_prefix,
    resolve_tag,
)
from deploy.schema import ValidationError

if TYPE_CHECKING:
    from pathlib import Path

REPOSITORY = "https://github.com/VINIClUS/CnesData"
BASE = "https://releases.cnesdata.com.br/"
NOW = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("tag", "expected"),
    [
        ("dumpagent-go-v0.1.3", ("v0.1.3", "stable")),
        ("dumpagent-go-v0.1.3-rc.1", ("v0.1.3-rc.1", "rc")),
        ("dumpagent-go-v1.20.0-beta.2", ("v1.20.0-beta.2", "rc")),
    ],
)
def test_tag_vira_versao_e_canal_por_regex(tag: str, expected: tuple[str, str]) -> None:
    assert resolve_tag(tag) == expected


@pytest.mark.parametrize(
    "tag",
    ["v0.1.3", "dumpagent-go-v0.1", "dumpagent-go-v0.1.3-rc1", "dumpagent-go-v0.1.3\n", ""],
)
def test_tag_fora_do_formato_e_recusada(tag: str) -> None:
    with pytest.raises(DumpagentError, match="version_invalid"):
        resolve_tag(tag)


@pytest.mark.parametrize(
    ("candidate", "current", "expected"),
    [
        ("v0.1.10", "v0.1.9", True),
        ("v0.1.9", "v0.1.10", False),
        ("v0.2.0", "v0.2.0-rc.9", True),
        ("v0.2.0-rc.10", "v0.2.0-rc.9", True),
        ("v0.2.0-rc.1", "v0.2.0", False),
        ("v0.2.0", "v0.2.0", False),
        ("v0.2.0-beta.1", "v0.2.0-alpha.3", True),
    ],
)
def test_comparacao_semver_do_guard_de_canal(candidate: str, current: str, expected: bool) -> None:
    assert is_newer(candidate, current) is expected


def test_prefixo_do_dry_run_isola_o_build() -> None:
    assert object_prefix("v0.1.3", None) == "dumpagent/v0.1.3"
    assert object_prefix("v0.1.3-rc.1", "42") == "dumpagent/_dryrun/42/v0.1.3-rc.1"


def _zip(path: Path, names: tuple[str, ...] = ("dumpagent.exe",)) -> Path:
    with zipfile.ZipFile(path, "w") as archive:
        for name in names:
            archive.writestr(name, b"MZ" + name.encode())
    return path


def _input(zip_path: Path, prefix: str = "dumpagent/v0.1.3") -> ManifestInput:
    return ManifestInput(
        version="v0.1.3",
        channel="stable",
        tag="dumpagent-go-v0.1.3",
        zip_path=zip_path,
        base_url=BASE,
        repository_url=REPOSITORY,
        prefix=prefix,
        min_supported="v0.1.0",
    )


def test_manifesto_aponta_para_o_r2_e_o_release_com_sha_e_tamanho(tmp_path: Path) -> None:
    archive = _zip(tmp_path / "dumpagent-v0.1.3-windows-amd64.zip")
    manifest = build_manifest(_input(archive), NOW)
    artifact = manifest["artifacts"]["windows-amd64"]
    assert artifact["url"] == (
        "https://releases.cnesdata.com.br/dumpagent/v0.1.3/windows-amd64/"
        "dumpagent-v0.1.3-windows-amd64.zip"
    )
    assert artifact["fallback_url"] == (
        f"{REPOSITORY}/releases/download/dumpagent-go-v0.1.3/dumpagent-v0.1.3-windows-amd64.zip"
    )
    assert artifact["size"] == archive.stat().st_size
    assert manifest["release_notes_url"] == f"{REPOSITORY}/releases/tag/dumpagent-go-v0.1.3"
    assert manifest["released_at"] == "2026-12-15T10:00:00Z"
    assert manifest["min_supported_version"] == "v0.1.0"


def test_manifesto_fora_do_schema_e_recusado(tmp_path: Path) -> None:
    archive = _zip(tmp_path / "dumpagent-v0.1.3-windows-amd64.zip")
    broken = _input(archive)
    with pytest.raises(ValidationError, match="min_supported_version"):
        build_manifest(ManifestInput(**{**broken.__dict__, "min_supported": "0.1"}), NOW)
    with pytest.raises(DumpagentError, match="base_url"):
        build_manifest(ManifestInput(**{**broken.__dict__, "base_url": ""}), NOW)


@pytest.mark.parametrize(
    "names",
    [("dumpagent.exe", "extra.txt"), ("dir/dumpagent.exe",), ()],
    ids=["extra", "caminho", "vazio"],
)
def test_zip_precisa_ter_so_o_exe_na_raiz(tmp_path: Path, names: tuple[str, ...]) -> None:
    with pytest.raises(DumpagentError, match="zip_content_invalid"):
        check_zip(_zip(tmp_path / "x.zip", names))


def test_cli_resolve_e_manifest(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["resolve", "--tag", "dumpagent-go-v0.1.3-rc.1", "--field", "channel"]) == 0
    assert capsys.readouterr().out == "rc\n"
    archive = _zip(tmp_path / "dumpagent-v0.1.3-windows-amd64.zip")
    minimum = tmp_path / "MIN_SUPPORTED_VERSION"
    minimum.write_text("v0.1.0\n")
    out = tmp_path / "release.json"
    arguments = [
        "manifest",
        "--tag",
        "dumpagent-go-v0.1.3",
        "--zip",
        str(archive),
        "--base-url",
        BASE,
        "--repository-url",
        REPOSITORY,
        "--dry-run-build",
        "7",
        "--min-supported-file",
        str(minimum),
        "--out",
        str(out),
    ]
    assert main(arguments) == 0
    manifest = json.loads(out.read_text())
    url = manifest["artifacts"]["windows-amd64"]["url"]
    assert "/dumpagent/_dryrun/7/v0.1.3/windows-amd64/" in url
