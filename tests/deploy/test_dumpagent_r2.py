"""R2 do dumpagent: preflight fail-closed, objetos imutáveis e guard do manifesto de canal."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from deploy.dumpagent.r2 import R2Error, main, preflight, promote_channel, upload

RUNBOOK = Path(__file__).resolve().parents[2] / "docs/runbooks/dumpagent-release.md"
BUCKET = "cnesdata-releases"
NOT_FOUND = "An error occurred (404) when calling the HeadObject operation: Not Found"


class FakeAws:
    def __init__(self, objects: dict[str, bytes] | None = None, error: str | None = None) -> None:
        self.objects = dict(objects or {})
        self.error = error
        self.calls: list[list[str]] = []

    def __call__(self, command: list[str]) -> subprocess.CompletedProcess[str]:
        self.calls.append(command)
        if self.error is not None:
            return subprocess.CompletedProcess(command, 255, "", self.error)
        if command[1:3] == ["s3api", "head-object"]:
            key = command[command.index("--key") + 1]
            return self._result(command, key in self.objects, "")
        source, target = command[3], command[4]
        if target == "-":
            key = source.removeprefix(f"s3://{BUCKET}/")
            body = self.objects.get(key, b"").decode()
            return self._result(command, key in self.objects, body)
        self.objects[target.removeprefix(f"s3://{BUCKET}/")] = b"{}"
        return subprocess.CompletedProcess(command, 0, "", "")

    def _result(
        self, command: list[str], found: bool, body: str
    ) -> subprocess.CompletedProcess[str]:
        if found:
            return subprocess.CompletedProcess(command, 0, body, "")
        return subprocess.CompletedProcess(command, 1, "", NOT_FOUND)


def test_preflight_passa_so_com_404_nas_duas_chaves() -> None:
    aws = FakeAws()
    preflight(aws, BUCKET, "dumpagent/v0.1.3", "v0.1.3")
    keys = [call[call.index("--key") + 1] for call in aws.calls]
    assert keys == [
        "dumpagent/v0.1.3/release.json",
        "dumpagent/v0.1.3/windows-amd64/dumpagent-v0.1.3-windows-amd64.zip",
    ]


def test_preflight_recusa_versao_com_zip_ja_publicado() -> None:
    aws = FakeAws({"dumpagent/v0.1.3/windows-amd64/dumpagent-v0.1.3-windows-amd64.zip": b"z"})
    with pytest.raises(R2Error, match="version_already_published"):
        preflight(aws, BUCKET, "dumpagent/v0.1.3", "v0.1.3")


def test_versao_ja_publicada_manda_publicar_versao_nova() -> None:
    aws = FakeAws({"dumpagent/v0.1.3/release.json": b"{}"})
    with pytest.raises(R2Error, match=r"version_already_published .* action=publish_new_version"):
        preflight(aws, BUCKET, "dumpagent/v0.1.3", "v0.1.3")


def test_runbook_do_jenkins_publica_versao_nova_em_vez_de_re_rodar_depois_do_r2() -> None:
    text = RUNBOOK.read_text(encoding="utf-8")
    section = text[
        text.index("## Cortando um release pelo Jenkins") : text.index(
            "## Convenção de tag e canal"
        )
    ]
    assert "action=publish_new_version" in section
    assert "rode o job de novo depois de corrigir" not in section


def test_preflight_falha_fechado_em_erro_que_nao_e_404() -> None:
    aws = FakeAws(error="An error occurred (403) when calling the HeadObject operation: Forbidden")
    with pytest.raises(R2Error, match="head_object_error"):
        preflight(aws, BUCKET, "dumpagent/v0.1.3", "v0.1.3")


def test_upload_grava_zip_sha_e_manifesto_imutaveis(tmp_path: Path) -> None:
    aws = FakeAws()
    upload(aws, BUCKET, "dumpagent/_dryrun/7/v0.1.3", tmp_path)
    targets = [call[4] for call in aws.calls]
    base = f"s3://{BUCKET}/dumpagent/_dryrun/7/v0.1.3"
    zip_key = "windows-amd64/dumpagent-v0.1.3-windows-amd64.zip"
    assert targets == [f"{base}/{zip_key}", f"{base}/{zip_key}.sha256", f"{base}/release.json"]
    for call in aws.calls:
        assert call[call.index("--cache-control") + 1] == "public, max-age=31536000, immutable"


def test_canal_novo_copia_com_replace_e_ttl_curto() -> None:
    aws = FakeAws()
    assert promote_channel(aws, BUCKET, "stable", "v0.1.3") is True
    copy = aws.calls[-1]
    assert copy[3:5] == [
        f"s3://{BUCKET}/dumpagent/v0.1.3/release.json",
        f"s3://{BUCKET}/dumpagent/stable/latest.json",
    ]
    assert copy[copy.index("--metadata-directive") + 1] == "REPLACE"
    assert copy[copy.index("--cache-control") + 1] == "public, max-age=60, must-revalidate"


def test_canal_com_versao_mais_nova_nao_e_rebaixado() -> None:
    aws = FakeAws({"dumpagent/stable/latest.json": json.dumps({"version": "v0.2.0"}).encode()})
    assert promote_channel(aws, BUCKET, "stable", "v0.1.3") is False
    assert all(call[4] == "-" for call in aws.calls if call[1:3] == ["s3", "cp"])


def test_leitura_do_canal_com_erro_que_nao_e_404_bloqueia() -> None:
    aws = FakeAws(error="An error occurred (403) when calling the GetObject operation: Forbidden")
    with pytest.raises(R2Error, match="channel_manifest_read_error"):
        promote_channel(aws, BUCKET, "rc", "v0.1.3-rc.1")


def test_cli_preflight_usa_o_prefixo_do_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    aws = FakeAws()
    monkeypatch.setattr("deploy.dumpagent.r2.run_aws", aws)
    assert (
        main(
            [
                "preflight",
                "--bucket",
                BUCKET,
                "--tag",
                "dumpagent-go-v0.1.3",
                "--dry-run-build",
                "9",
            ]
        )
        == 0
    )
    first = aws.calls[0]
    assert first[first.index("--key") + 1] == "dumpagent/_dryrun/9/v0.1.3/release.json"
