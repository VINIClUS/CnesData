"""Adapters de código morto do knip (web) e do deadcode (Go), e a config versionada deles."""

from __future__ import annotations

import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts.quality.adapters import go_deadcode, knip

_ROOT = Path(__file__).resolve().parents[2]
_AGENT = _ROOT / "apps/dump_agent_go"
_NIGHTLY = _ROOT / ".github/workflows/quality-nightly.yml"


def _knip_row(file: str, **issues: list[object]) -> dict[str, object]:
    return {"file": file, "owners": [], "exports": [], "files": [], **issues}


def test_relatorio_do_knip_vira_chaves_com_o_caminho_do_app() -> None:
    report = {
        "issues": [
            _knip_row("src/a.ts", exports=[{"name": "SOBRA", "line": 3, "col": 14}]),
            _knip_row("src/b.ts", files=[{"name": "src/b.ts"}], types=[{"name": "Tipo"}]),
            _knip_row("package.json", dependencies=[{"name": "@radix-ui/react-slot"}]),
            _knip_row("eslint.config.js", unlisted=[{"name": "@eslint/js"}]),
            _knip_row("src/c.ts", duplicates=[[{"name": "a"}, {"name": "b"}]]),
        ],
        "suppressed": [],
    }

    assert knip.keys(json.dumps(report), "apps/web") == [
        "apps/web/eslint.config.js::unlisted::@eslint/js",
        "apps/web/package.json::dependencies::@radix-ui/react-slot",
        "apps/web/src/a.ts::exports::SOBRA",
        "apps/web/src/b.ts::files::file",
        "apps/web/src/b.ts::types::Tipo",
        "apps/web/src/c.ts::duplicates::a+b",
    ]


def test_supressao_do_knip_tambem_vira_chave_para_passar_pelo_ratchet() -> None:
    report = {
        "issues": [],
        "suppressed": [_knip_row("src/a.ts", optionalPeerDependencies=[{"name": "x"}])],
    }

    assert knip.keys(json.dumps(report), "apps/web") == [
        "apps/web/src/a.ts::suppressed-optional-peer-dependencies::x"
    ]


def test_knip_json_versionado_so_restringe_o_projeto_e_ignora_codigo_gerado() -> None:
    config = json.loads((_ROOT / "apps/web_dashboard/knip.json").read_text(encoding="utf-8"))

    package = json.loads((_ROOT / "apps/web_dashboard/package.json").read_text(encoding="utf-8"))

    assert set(config) == {"project", "ignore"}
    assert config["ignore"] == ["src/api/generated.ts"]
    assert package["scripts"]["knip"] == "knip --no-gitignore"


def _deadcode(*funcs: tuple[str, str]) -> str:
    entries = [
        {"Name": name, "Position": {"File": file, "Line": 7, "Col": 6}} for file, name in funcs
    ]
    return json.dumps([{"Name": "p", "Path": "m/p", "Funcs": entries}])


def test_go_morta_so_se_todo_goos_que_compila_o_arquivo_a_reporta(tmp_path: Path) -> None:
    module = tmp_path / "apps/agente"
    linux = (
        _deadcode(("comum.go", "Morta"), ("x_unix.go", "SoUnix")),
        {module / "comum.go", module / "x_unix.go"},
    )
    windows = (
        _deadcode(("comum.go", "Morta"), ("comum.go", "VivaNoLinux"), ("x_windows.go", "SoWin")),
        {module / "comum.go", module / "x_windows.go"},
    )

    assert go_deadcode.keys([linux, windows], module, "apps/agente") == [
        "apps/agente/comum.go::unreachable-func::Morta",
        "apps/agente/x_unix.go::unreachable-func::SoUnix",
        "apps/agente/x_windows.go::unreachable-func::SoWin",
    ]


@pytest.mark.parametrize("payload", ["null", "[]", ""])
def test_go_sem_funcao_morta_nao_gera_chave(tmp_path: Path, payload: str) -> None:
    assert go_deadcode.keys([(payload, {tmp_path / "a.go"})], tmp_path, "apps/agente") == []


def test_go_main_le_pares_json_e_lista_de_arquivos(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = tmp_path / "apps/agente"
    module.mkdir(parents=True)
    (tmp_path / "linux.json").write_text(_deadcode(("a.go", "Morta")), encoding="utf-8")
    (tmp_path / "linux.files").write_text(f"{module / 'a.go'}\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)

    rc = go_deadcode.main(["apps/agente", "linux.json", "linux.files"])

    assert (rc, out.getvalue()) == (0, "apps/agente/a.go::unreachable-func::Morta\n")


def test_deadcode_vem_de_modfile_proprio_e_o_go_mod_do_agente_fica_sem_o_tool() -> None:
    tools = (_AGENT / "tools.go.mod").read_text(encoding="utf-8")

    for name in ("go.mod", "go.sum"):
        assert "golang.org/x/tools" not in (_AGENT / name).read_text(encoding="utf-8")
    assert "\ntool golang.org/x/tools/cmd/deadcode\n" in tools
    assert "golang.org/x/tools v0.52.0" in (_AGENT / "tools.go.sum").read_text(encoding="utf-8")


def _steps_using(job: dict[str, Any], action: str) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = job["steps"]
    return [step for step in steps if str(step.get("uses", "")).startswith(f"{action}@")]


def test_nightly_pina_o_go_do_release_e_so_o_job_de_flag_escreve_no_pr() -> None:
    jobs: dict[str, Any] = yaml.safe_load(_NIGHTLY.read_text(encoding="utf-8"))["jobs"]
    heavy, flag = jobs["heavy"], jobs["flag-violation"]

    assert heavy["permissions"] == {"contents": "read"}
    assert [step["with"]["go-version"] for step in _steps_using(heavy, "actions/setup-go")] == [
        "1.26.12"
    ]
    assert flag["needs"] == ["heavy", "mutation"]
    assert " ".join(flag["if"].split()) == (
        "!cancelled() && github.event_name == 'pull_request' && "
        "(needs.heavy.result == 'failure' || needs.mutation.result == 'failure')"
    )
    assert flag["permissions"] == {
        "contents": "read",
        "pull-requests": "write",
        "issues": "write",
    }
    assert all(str(step.get("uses", "actions/")).startswith("actions/") for step in flag["steps"])
