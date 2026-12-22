"""Toolchain Go do release do dumpagent: pins do CI de PR, sha256 oficiais e cgo do gate."""

from __future__ import annotations

import re
import sys
from typing import TYPE_CHECKING, Any, cast

import pytest
import yaml

from tests.deploy._ci_fakes import FAKE, ROOT, fake_tools, run_script, tool_calls

if TYPE_CHECKING:
    from pathlib import Path

SCRIPT = ROOT / "deploy/ci/dumpagent.sh"
WORKFLOW = ROOT / ".github/workflows/dump-agent-go.yml"
CI = ROOT / ".github/workflows/ci.yml"
GO_MOD = ROOT / "apps/dump_agent_go/go.mod"
GOLANGCI = ROOT / "apps/dump_agent_go/.golangci.yml"

# Conferidos em https://go.dev/dl/?mode=json&include=all e no
# golangci-lint-<versão>-checksums.txt do release; bump de versão exige a linha nova aqui.
OFFICIAL_SHA256 = {
    "go1.26.12.linux-amd64.tar.gz": "625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f",  # noqa: E501
    "golangci-lint-2.14.0-linux-amd64.tar.gz": "ab90aeb7b066f92a33415b638a50fe5344bbb75a0d32ad30cc248d88f81032ab",  # noqa: E501
}

CURL_FAKE = r"""#!/usr/bin/env bash
printf 'curl %s\n' "$*" >> "$CALLS"
while [ "$#" -gt 0 ]; do
  [ "$1" = -o ] && printf 'tarball adulterado' > "$2"
  shift
done
"""

SHA256SUM_FAKE = r"""#!/usr/bin/env bash
printf 'sha256sum %s\n' "$*" >> "$CALLS"
[ "$1" != --check ] || cat > /dev/null
"""

GO_FAKE = r"""#!/usr/bin/env bash
printf 'go CGO_ENABLED=%s GOOS=%s %s\n' "${CGO_ENABLED-unset}" "${GOOS-unset}" "$*" >> "$CALLS"
case "$1" in
  test) printf 'mode: atomic\n' > coverage.out ;;
  tool) printf 'total:\t(statements)\t80.0%%\n' ;;
  build)
    while [ "$#" -gt 0 ]; do
      [ "$1" = -o ] && [ "$2" != /dev/null ] && printf 'MZ' > "$2"
      shift
    done ;;
esac
"""

LINT_FAKE = r"""#!/usr/bin/env bash
printf 'golangci-lint GOOS=%s %s\n' "${GOOS-unset}" "$*" >> "$CALLS"
"""

ZIP_FAKE = r"""#!/usr/bin/env bash
printf 'zip %s\n' "$*" >> "$CALLS"
exec "$REAL_PYTHON" -m zipfile -c "$2" "$3"
"""

RELEASE_ENV = {
    "TAG": "dumpagent-go-v0.1.3",
    "BUILD_NUMBER": "7",
    "CNESDATA_RELEASES_PUBLIC_BASE_URL": "https://r.example",
}


def _pin(name: str) -> str:
    match = re.search(rf'^{name}="([^"]+)"$', SCRIPT.read_text(), re.MULTILINE)
    assert match, f"pin_missing name={name}"
    return match.group(1)


def _lint_test_steps() -> list[dict[str, Any]]:
    workflow = cast("dict[str, Any]", yaml.safe_load(WORKFLOW.read_text(encoding="utf-8")))
    return cast("list[dict[str, Any]]", workflow["jobs"]["lint-test-linux"]["steps"])


def _version(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split("."))


def test_go_do_release_e_da_serie_do_ci_de_pr() -> None:
    series = [
        step["with"]["go-version"]
        for step in _lint_test_steps()
        if str(step.get("uses", "")).startswith("actions/setup-go@")
    ]
    assert len(series) == 1
    assert _pin("GO_VERSION").startswith(f"{series[0]}.")


def test_go_do_release_atende_go_e_toolchain_do_go_mod() -> None:
    text = GO_MOD.read_text()
    go_line = re.search(r"^go (\S+)$", text, re.MULTILINE)
    assert go_line
    assert _version(_pin("GO_VERSION")) >= _version(go_line.group(1))
    toolchain = re.search(r"^toolchain go(\S+)$", text, re.MULTILINE)
    assert toolchain is None or toolchain.group(1) == _pin("GO_VERSION")


def test_golangci_lint_do_release_e_o_do_ci_de_pr() -> None:
    runs = "\n".join(str(step.get("run", "")) for step in _lint_test_steps())
    installed = re.findall(r"golangci-lint/v2/cmd/golangci-lint@v(\S+)", runs)
    assert installed == [_pin("GOLANGCI_LINT_VERSION")]


def test_job_required_usa_o_mesmo_go_e_golangci_lint_do_release() -> None:
    workflow = cast("dict[str, Any]", yaml.safe_load(CI.read_text(encoding="utf-8")))
    steps = workflow["jobs"]["lint-test-coverage"]["steps"]
    series = [
        step["with"]["go-version"]
        for step in steps
        if str(step.get("uses", "")).startswith("actions/setup-go@")
    ]
    runs = "\n".join(str(step.get("run", "")) for step in steps)
    installed = re.findall(r"golangci-lint/v2/cmd/golangci-lint@v(\S+)", runs)
    assert len(series) == 1
    assert _pin("GO_VERSION").startswith(f"{series[0]}.")
    assert installed == [_pin("GOLANGCI_LINT_VERSION")]


def test_sha256_fixados_sao_os_oficiais_das_versoes() -> None:
    go_tarball = f"go{_pin('GO_VERSION')}.linux-amd64.tar.gz"
    lint_tarball = f"golangci-lint-{_pin('GOLANGCI_LINT_VERSION')}-linux-amd64.tar.gz"
    assert _pin("GO_SHA256") == OFFICIAL_SHA256[go_tarball]
    assert _pin("GOLANGCI_LINT_SHA256") == OFFICIAL_SHA256[lint_tarball]


def test_agente_nao_sobrescreve_o_toolchain_fixado() -> None:
    text = SCRIPT.read_text()
    assert "GOTOOLCHAIN=local" in text
    assert "${GOTOOLCHAIN:-" not in text


@pytest.mark.parametrize(
    ("step", "extra"),
    [
        ("gate", {}),
        (
            "build",
            {
                "TAG": "dumpagent-go-v0.1.3",
                "CNESDATA_RELEASES_PUBLIC_BASE_URL": "https://r.example",
            },
        ),
    ],
)
def test_tarball_com_sha256_errado_para_antes_do_go(
    tmp_path: Path, step: str, extra: dict[str, str]
) -> None:
    env = fake_tools(tmp_path) | extra | {"GOTOOLCHAIN": "go1.20"}
    for name, body in (("curl", CURL_FAKE), ("go", FAKE), ("golangci-lint", FAKE), ("gcc", FAKE)):
        tool = tmp_path / "bin" / name
        tool.write_text(body)
        tool.chmod(0o755)
    result = run_script("dumpagent.sh", env, step)
    assert result.returncode != 0
    assert f"sha256_mismatch file=go{_pin('GO_VERSION')}.linux-amd64.tar.gz" in result.stderr
    assert tool_calls(tmp_path, "curl")[-1].endswith(
        f"https://go.dev/dl/go{_pin('GO_VERSION')}.linux-amd64.tar.gz"
    )
    assert not tool_calls(tmp_path, "go")
    assert not tool_calls(tmp_path, "golangci-lint")
    assert not list((tmp_path / "out/toolchain").glob("*.tar.gz*"))


def _toolchain_env(tmp_path: Path) -> dict[str, str]:
    env = fake_tools(tmp_path) | RELEASE_ENV | {"REAL_PYTHON": sys.executable}
    fakes = {
        "curl": CURL_FAKE,
        "sha256sum": SHA256SUM_FAKE,
        "tar": FAKE,
        "go": GO_FAKE,
        "golangci-lint": LINT_FAKE,
        "git": FAKE,
        "gcc": FAKE,
        "zip": ZIP_FAKE,
    }
    for name, body in fakes.items():
        tool = tmp_path / "bin" / name
        tool.write_text(body)
        tool.chmod(0o755)
    module = tmp_path / "out/src/apps/dump_agent_go"
    module.mkdir(parents=True)
    (module / "MIN_SUPPORTED_VERSION").write_text("v0.1.0\n")
    return env


def test_gate_roda_so_o_teste_race_com_cgo_ligado(tmp_path: Path) -> None:
    result = run_script("dumpagent.sh", _toolchain_env(tmp_path), "gate")
    assert result.returncode == 0, result.stderr
    assert "gate=passed coverage=80.0" in result.stdout
    calls = tool_calls(tmp_path, "go")
    race = [call for call in calls if " test -race " in call]
    assert race == [call for call in calls if call.startswith("CGO_ENABLED=1 ")]
    assert len(race) == 1
    assert all(call.startswith("CGO_ENABLED=unset ") for call in calls if call not in race)


def test_gate_lint_inclui_depguard_do_windows_e_gofmt_na_arvore_com_as_regras(
    tmp_path: Path,
) -> None:
    env = _toolchain_env(tmp_path)
    (tmp_path / "out/src/apps/dump_agent_go/.golangci.yml").write_text(GOLANGCI.read_text())
    result = run_script("dumpagent.sh", env, "gate")
    assert result.returncode == 0, result.stderr
    assert "gate_go_lint_skipped" not in result.stdout
    assert tool_calls(tmp_path, "golangci-lint") == [
        "GOOS=unset version",
        "GOOS=unset run --timeout=10m",
        "GOOS=windows run --timeout=10m --enable-only depguard",
        "GOOS=unset fmt --diff",
    ]


def test_gate_lint_nao_depende_do_nome_das_regras_de_depguard(tmp_path: Path) -> None:
    env = _toolchain_env(tmp_path)
    renamed = GOLANGCI.read_text().replace("dominio-sem-http", "regra-renomeada")
    (tmp_path / "out/src/apps/dump_agent_go/.golangci.yml").write_text(renamed)
    result = run_script("dumpagent.sh", env, "gate")
    assert result.returncode == 0, result.stderr
    assert "gate_go_lint_skipped" not in result.stdout
    assert "GOOS=windows run --timeout=10m --enable-only depguard" in tool_calls(
        tmp_path, "golangci-lint"
    )


@pytest.mark.parametrize(
    "config",
    [None, 'version: "2"\nlinters:\n  enable:\n    - govet\n'],
    ids=["sem_config", "config_sem_regras"],
)
def test_gate_pula_depguard_do_windows_e_gofmt_na_arvore_de_tag_sem_as_regras(
    tmp_path: Path, config: str | None
) -> None:
    env = _toolchain_env(tmp_path)
    if config is not None:
        (tmp_path / "out/src/apps/dump_agent_go/.golangci.yml").write_text(config)
    result = run_script("dumpagent.sh", env, "gate")
    assert result.returncode == 0, result.stderr
    assert "gate_go_lint_skipped reason=tree_without_rules" in result.stdout
    assert "gate=passed coverage=80.0" in result.stdout
    assert tool_calls(tmp_path, "golangci-lint") == [
        "GOOS=unset version",
        "GOOS=unset run --timeout=10m",
    ]


def test_build_windows_compila_com_cgo_desligado(tmp_path: Path) -> None:
    result = run_script("dumpagent.sh", _toolchain_env(tmp_path), "build")
    assert result.returncode == 0, result.stderr
    builds = [call for call in tool_calls(tmp_path, "go") if " build " in call]
    assert len(builds) == 1
    assert builds[0].startswith("CGO_ENABLED=0 GOOS=windows build -trimpath ")


def test_gate_sem_compilador_c_para_antes_do_toolchain(tmp_path: Path) -> None:
    env = _toolchain_env(tmp_path)
    (tmp_path / "bin/gcc").unlink()
    result = run_script("dumpagent.sh", env | {"PATH": str(tmp_path / "bin")}, "gate")
    assert result.returncode != 0
    assert "dumpagent_gate=missing_c_compiler cc=gcc" in result.stderr
    assert not (tmp_path / "calls").exists()
