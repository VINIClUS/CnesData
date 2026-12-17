"""Contrato dos gates de PR que vieram do verify-production: secret-scan e dist do dashboard."""

from __future__ import annotations

import re
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github/workflows"
DOCKERFILE = ROOT / "apps/web_dashboard/Dockerfile"
SCAN_COMMAND = (
    "trivy fs . --scanners secret --exit-code 1 --skip-dirs .git --skip-dirs .venv "
    "--skip-dirs node_modules --skip-dirs .superpowers"
)
STAGE = re.compile(r"^FROM\s+(?P<base>\S+)(?:\s+AS\s+(?P<name>\S+))?$", re.IGNORECASE)
PINNED_USES = re.compile(r"\s+(?:- )?uses: [\w./-]+@[0-9a-f]{40} # v\d+(?:\.\d+)*")


def _workflow(name: str) -> dict[Any, Any]:
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def _install_trivy(job: dict[str, Any]) -> dict[str, Any]:
    return next(step for step in job["steps"] if step.get("name") == "Install Trivy")


def _stages() -> dict[str, list[str]]:
    stages: dict[str, list[str]] = {}
    current: list[str] = []
    for line in DOCKERFILE.read_text(encoding="utf-8").replace("\\\n", " ").splitlines():
        match = STAGE.match(line.strip())
        if match:
            current = [match["base"]]
            stages[match["name"] or f"#{len(stages)}"] = current
        elif current:
            current.append(line.strip())
    return stages


def _dependencies(lines: list[str]) -> set[str]:
    found = {lines[0]}
    for line in lines[1:]:
        found.update(re.findall(r"--from=(\S+)", line))
    return found


def _closure(target: str) -> set[str]:
    stages = _stages()
    seen: set[str] = set()
    pending = [target]
    while pending:
        name = pending.pop()
        if name in seen or name not in stages:
            continue
        seen.add(name)
        pending.extend(_dependencies(stages[name]))
    return seen


def _copied_sources(target: str) -> set[str]:
    stages = _stages()
    sources: set[str] = set()
    for name in _closure(target):
        for line in stages[name][1:]:
            words = line.split()
            if not words or words[0].upper() != "COPY" or "--from=" in line:
                continue
            sources.update(word for word in words[1:-1] if not word.startswith("--"))
    return sources


def _covered(source: str, patterns: list[str]) -> bool:
    probe = source + "x" if source.endswith("/") else source
    return any(fnmatchcase(probe, pattern) for pattern in patterns)


def test_secret_scan_instala_trivy_verificado_e_fixa_actions_por_sha() -> None:
    job = _workflow("trivy.yml")["jobs"]["secret-scan"]
    install = _install_trivy(job)
    reference = _install_trivy(_workflow("infra-native.yml")["jobs"]["opentofu-native"])
    commands = "\n".join(" ".join(step.get("run", "").split()) for step in job["steps"])

    assert job["permissions"] == {"contents": "read"}
    for step in job["steps"]:
        if "uses" in step:
            assert re.fullmatch(r"[\w/-]+@[0-9a-f]{40}", step["uses"]), step["uses"]
    assert "aquasecurity/trivy-action" not in yaml.safe_dump(job)
    assert install["env"] == reference["env"]
    assert install["env"]["TRIVY_VERSION"] == "0.74.0"
    assert "sha256sum -c -" in install["run"]
    assert SCAN_COMMAND in commands


def test_trivy_fixa_toda_action_por_commit_com_a_tag_em_comentario() -> None:
    text = (WORKFLOWS / "trivy.yml").read_text(encoding="utf-8")
    uses = [line for line in text.splitlines() if "uses:" in line]

    assert uses
    assert [line.strip() for line in uses if not PINNED_USES.fullmatch(line)] == []


def test_varredura_do_dockerfile_enxerga_as_fontes_do_dist_test() -> None:
    sources = _copied_sources("dist")

    assert {"dist", "dist-test", "dist-build", "source"} <= _closure("dist")
    assert "builder" not in _closure("dist")
    assert {"packages/cnes_domain/", "deploy/", "tests/deploy/", "uv.lock", "pytest.ini"} <= sources


def test_dist_dispara_em_toda_fonte_que_o_dist_test_copia() -> None:
    workflow = _workflow("web-dashboard.yml")
    patterns = workflow[True]["pull_request"]["paths"]

    assert "dist" in workflow["jobs"]
    missing = sorted(src for src in _copied_sources("dist") if not _covered(src, patterns))
    assert missing == []
    assert _covered("apps/web_dashboard/Dockerfile", patterns)
