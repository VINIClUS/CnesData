"""Preâmbulo da promoção: respostas grandes da API vão por arquivo, nunca pela linha de comando."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from release.build_candidate import VERIFY_JOBS
from scripts.promotion._api_static_preamble import check_preamble
from tests.production.delivery.conftest import require_tool

REPO = Path(__file__).resolve().parents[3]
WORKFLOWS = REPO / ".github/workflows"
SHA = "a" * 40
COMPARE = {"status": "ahead", "merge_base_commit": {"sha": SHA}}
PAGE_SIZE = 100
RUNS = 140
MAX_ARG_STRLEN = 128 * 1024
GH_STUB = """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$GH_STUB_DIR/calls.log"
case "$*" in
  "api repos/octo/repo/compare/"*) cat "$GH_STUB_DIR/compare.json" ;;
  "api --paginate --slurp repos/octo/repo/commits/"*"/check-runs?per_page=100")
    cat "$GH_STUB_DIR/pages.json" ;;
  *) exit 64 ;;
esac
"""
PRE_FIX_STEP = """
compare="$(gh api "repos/$REPOSITORY/compare/$SOURCE_SHA...main")"
checks="$(gh api --paginate --slurp \\
  "repos/$REPOSITORY/commits/$SOURCE_SHA/check-runs?per_page=100" \\
  | jq '{total_count: .[0].total_count, check_runs: [.[].check_runs[]]}')"
jq -n --arg sha "$SOURCE_SHA" --argjson compare "$compare" --argjson checks "$checks" \\
  '{source_sha: $sha, compare: $compare, check_runs: $checks}' > "$EVIDENCE"
"""
FLAG = r"(?<![\w-])(?:--argjson|--arg|--raw-field|--field|-f|-F)"
ASSIGNMENT = re.compile(r"\b(\w+)=\"?\$\(")


def _balanced(text: str, start: int) -> str:
    depth = 1
    for index in range(start, len(text)):
        depth += {"(": 1, ")": -1}.get(text[index], 0)
        if depth == 0:
            return text[start:index]
    return text[start:]


def _argv_leaks(script: str) -> list[str]:
    leaks = re.findall(FLAG + r"\s+\w+(?:=|\s+)\"?\$\([^)]*\bgh\b", script)
    names = {
        m.group(1)
        for m in ASSIGNMENT.finditer(script)
        if re.search(r"\bgh\b", _balanced(script, m.end()))
    }
    for name in sorted(names):
        leaks += re.findall(FLAG + r"\s+\w+(?:=|\s+)\"?\$\{?" + name + r"\b", script)
    return leaks


def _run(number: int, name: str, conclusion: str = "success") -> dict[str, Any]:
    return {
        "id": number,
        "name": name,
        "head_sha": SHA,
        "status": "completed",
        "conclusion": conclusion,
        "app": {"id": 15368},
        "output": {"title": name, "summary": "x" * 1500},
    }


def _runs(conclusion: str = "success", failing: str = "") -> list[dict[str, Any]]:
    names = sorted(VERIFY_JOBS) + [f"filler-{n}" for n in range(RUNS - len(VERIFY_JOBS))]
    return [
        _run(n, name, "failure" if name == failing else conclusion)
        for n, name in enumerate(names, start=1)
    ]


def _pages(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {"total_count": len(runs), "check_runs": runs[start : start + PAGE_SIZE]}
        for start in range(0, len(runs), PAGE_SIZE)
    ]


def _preamble_step() -> dict[str, Any]:
    workflow = yaml.safe_load((WORKFLOWS / "promote-production.yml").read_text(encoding="utf-8"))
    [step] = [
        s
        for s in workflow["jobs"]["preamble"]["steps"]
        if s.get("name", "").startswith("Recusar SHA")
    ]
    return step


def _execute(tmp_path: Path, runs: list[dict[str, Any]]) -> subprocess.CompletedProcess[str]:
    require_tool("jq")
    stub = tmp_path / "stub"
    stub.mkdir()
    for name, text in {
        "gh": GH_STUB,
        "python": f'#!/usr/bin/env bash\nexec "{sys.executable}" "$@"\n',
    }.items():
        (stub / name).write_text(text, encoding="utf-8")
        (stub / name).chmod(0o755)
    (stub / "compare.json").write_text(json.dumps(COMPARE), encoding="utf-8")
    (stub / "pages.json").write_text(json.dumps(_pages(runs)), encoding="utf-8")
    script = tmp_path / "step.sh"
    script.write_text(_preamble_step()["run"], encoding="utf-8")
    env = {
        **os.environ,
        "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
        "GH_STUB_DIR": str(stub),
        "GH_TOKEN": "t",
        "REPOSITORY": "octo/repo",
        "SOURCE_SHA": SHA,
        "EVIDENCE": str(tmp_path / "preamble.json"),
    }
    return subprocess.run(  # noqa: S603 -- Executes the checked-in step script with stub tools.
        [require_tool("bash"), "-e", str(script)],
        cwd=REPO,
        env=env,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )


def test_massa_de_check_runs_do_teste_excede_o_limite_de_um_argumento() -> None:
    compact = json.dumps({"total_count": RUNS, "check_runs": _runs()}, separators=(",", ":"))
    assert len(_runs()) > 60
    assert len(compact) > 200 * 1024 > MAX_ARG_STRLEN


def test_preambulo_aceita_check_runs_acima_de_128_kib_e_grava_a_evidencia_do_mesmo_formato(
    tmp_path: Path,
) -> None:
    done = _execute(tmp_path, _runs())
    assert done.returncode == 0, done.stderr
    evidence = json.loads((tmp_path / "preamble.json").read_text(encoding="utf-8"))
    assert list(evidence) == ["source_sha", "compare", "check_runs"]
    assert evidence == {
        "source_sha": SHA,
        "compare": COMPARE,
        "check_runs": {"total_count": RUNS, "check_runs": _runs()},
    }
    check_preamble(evidence)
    calls = (tmp_path / "stub/calls.log").read_text(encoding="utf-8").splitlines()
    assert calls == [
        f"api repos/octo/repo/compare/{SHA}...main",
        f"api --paginate --slurp repos/octo/repo/commits/{SHA}/check-runs?per_page=100",
    ]


def test_preambulo_recusa_check_obrigatorio_nao_verde_com_resposta_grande(
    tmp_path: Path,
) -> None:
    done = _execute(tmp_path, _runs(failing=sorted(VERIFY_JOBS)[0]))
    assert done.returncode == 1
    assert "check=not_green" in done.stderr


def test_passo_do_preambulo_mantem_o_env_e_nao_usa_expressoes_no_script() -> None:
    step = _preamble_step()
    assert set(step["env"]) == {"GH_TOKEN", "REPOSITORY", "SOURCE_SHA", "EVIDENCE"}
    assert "${{" not in step["run"]


def test_nenhum_workflow_passa_saida_da_gh_api_pela_linha_de_comando() -> None:
    leaks: dict[str, list[str]] = {}
    for path in sorted(WORKFLOWS.glob("*.yml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
        for job_name, job in (workflow.get("jobs") or {}).items():
            for step in job.get("steps", []):
                found = _argv_leaks(step.get("run", ""))
                if found:
                    leaks[f"{path.name}:{job_name}:{step.get('name')}"] = found
    assert leaks == {}


@pytest.mark.parametrize(
    "script",
    [
        PRE_FIX_STEP,
        "jq -n --arg body \"$(gh api repos/x/y)\" '{body: $body}'",
        'out="$(gh api repos/x/y)"\ngh api repos/x/z -f body="$out"',
    ],
)
def test_detector_de_argv_pega_resposta_da_gh_na_linha_de_comando(script: str) -> None:
    assert _argv_leaks(script)


@pytest.mark.parametrize(
    "script",
    [
        'gh api repos/x/y > "$WORK/y.json"\njq -n --slurpfile y "$WORK/y.json" \'$y[0]\'',
        'jq -n --arg sha "$SOURCE_SHA" --argjson run "$RUN_ID" \'{sha: $sha, run: $run}\'',
        'name="$(printf x)"\njq -n --arg name "$name" \'$name\'',
    ],
)
def test_detector_de_argv_ignora_arquivos_e_valores_curtos(script: str) -> None:
    assert _argv_leaks(script) == []
