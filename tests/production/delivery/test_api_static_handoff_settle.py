"""Passo do handoff: listagens da própria run em andamento assentam antes do consumidor estrito."""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

from tests.production.delivery.conftest import require_tool
from tests.production.delivery.test_api_static_handoff import evidence
from tests.production.delivery.test_api_static_rollback import CALLER, CALLER_REF, READY

REPO = Path(__file__).resolve().parents[3]
WORKFLOW = REPO / ".github/workflows/promote-production.yml"
RUN, ATTEMPT = CALLER["run_id"], CALLER["run_attempt"]
ACCEPTED = evidence("accepted")
ROOT = f"api repos/{CALLER['repository']}/actions"
JOBS_CALL = (f"api --paginate --slurp repos/{CALLER['repository']}/actions/runs/{RUN}"
             f"/attempts/{ATTEMPT}/jobs?per_page=100")
ARTIFACTS_CALL = f"{ROOT}/runs/{RUN}/artifacts?name=cnesdata-host-handoff-{RUN}-{ATTEMPT}"
ZIP_CALL = f"{ROOT}/artifacts/55/zip"
GH_STUB = f"""#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$GH_STUB_DIR/calls.log"
serve() {{
  local count
  count=$(( $(cat "$GH_STUB_DIR/$1.count" 2>/dev/null || echo 0) + 1 ))
  echo "$count" > "$GH_STUB_DIR/$1.count"
  cat "$GH_STUB_DIR/$1.$count.json"
}}
case "$*" in
  "{JOBS_CALL}") serve jobs ;;
  "{ARTIFACTS_CALL}") serve artifacts ;;
  "{ZIP_CALL}") cat "$GH_STUB_DIR/handoff.zip" ;;
  *) exit 64 ;;
esac
"""
SLEEP_STUB = """#!/usr/bin/env bash
printf 'sleep %s\\n' "$*" >> "$GH_STUB_DIR/calls.log"
"""
UV_STUB = f"""#!/usr/bin/env bash
[ "$1 $2 $3" = "run --no-sync python" ] || exit 64
shift 3
exec "{sys.executable}" "$@"
"""


def _step() -> dict[str, Any]:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    [step] = [
        s
        for s in workflow["jobs"]["host-outcome"]["steps"]
        if s.get("name", "").startswith("Autenticar o handoff")
    ]
    return step


def _job() -> dict[str, Any]:
    return copy.deepcopy(ACCEPTED.jobs["jobs"][0])


def _artifacts() -> dict[str, Any]:
    return copy.deepcopy(dict(ACCEPTED.artifacts))


def _pages(total: int, jobs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"total_count": total, "jobs": jobs}]


def _execute(
    tmp_path: Path, jobs: list[list[dict[str, Any]]], artifacts: list[dict[str, Any]]
) -> tuple[subprocess.CompletedProcess[str], list[str], Path]:
    require_tool("jq")
    stub = tmp_path / "stub"
    stub.mkdir()
    for name, text in {"gh": GH_STUB, "sleep": SLEEP_STUB, "uv": UV_STUB}.items():
        (stub / name).write_text(text, encoding="utf-8")
        (stub / name).chmod(0o755)
    for kind, reads in (("jobs", jobs), ("artifacts", artifacts)):
        for number, body in enumerate(reads, start=1):
            (stub / f"{kind}.{number}.json").write_text(json.dumps(body), encoding="utf-8")
    (stub / "handoff.zip").write_bytes(ACCEPTED.archive)
    script = tmp_path / "step.sh"
    script.write_text(_step()["run"], encoding="utf-8")
    work = tmp_path / "work"
    env = {
        **os.environ,
        "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
        "GH_STUB_DIR": str(stub),
        "GH_TOKEN": "t",
        "REPOSITORY": CALLER["repository"],
        "RUN_ID": str(RUN),
        "RUN_ATTEMPT": str(ATTEMPT),
        "SOURCE_SHA": CALLER["source_sha"],
        "CALLER_REF": CALLER_REF,
        "WORKFLOW_SHA": CALLER["workflow_sha"],
        "STATUS": "accepted",
        "HOST_EVIDENCE_SHA256": "7" * 64,
        "CLOSED_READY_SHA256": READY,
        "WORK": str(work),
    }
    done = subprocess.run(  # noqa: S603 -- Executes the checked-in step script with stub tools.
        [require_tool("bash"), "-e", str(script)],
        cwd=REPO,
        env=env,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )
    calls = (stub / "calls.log").read_text(encoding="utf-8").splitlines()
    return done, calls, work


def test_listagens_assentadas_na_primeira_leitura_liberam_o_estatico_sem_pausa(
    tmp_path: Path,
) -> None:
    done, calls, _ = _execute(tmp_path, [_pages(1, [_job()])], [_artifacts()])
    assert done.returncode == 0, done.stderr
    assert "host_outcome=accepted next=publish-static" in done.stderr
    assert calls == [JOBS_CALL, ARTIFACTS_CALL, ZIP_CALL]


def test_jobs_transitorio_na_primeira_leitura_assenta_na_segunda(tmp_path: Path) -> None:
    done, calls, work = _execute(
        tmp_path, [_pages(2, [_job()]), _pages(1, [_job()])], [_artifacts()]
    )
    assert done.returncode == 0, done.stderr
    assert "host_outcome=accepted next=publish-static" in done.stderr
    assert calls == [JOBS_CALL, "sleep 2", JOBS_CALL, ARTIFACTS_CALL, ZIP_CALL]
    assert json.loads((work / "jobs.json").read_text(encoding="utf-8")) == {
        "total_count": 1, "jobs": [_job()]}


def test_artifacts_transitorio_na_primeira_leitura_assenta_na_segunda(tmp_path: Path) -> None:
    done, calls, work = _execute(
        tmp_path, [_pages(1, [_job()])], [{"total_count": 1, "artifacts": []}, _artifacts()]
    )
    assert done.returncode == 0, done.stderr
    assert "host_outcome=accepted next=publish-static" in done.stderr
    assert calls == [JOBS_CALL, ARTIFACTS_CALL, "sleep 2", ARTIFACTS_CALL, ZIP_CALL]
    assert json.loads((work / "artifacts.json").read_text(encoding="utf-8")) == _artifacts()


def test_divergencia_que_persiste_em_cinco_leituras_chega_ao_consumidor_e_falha(
    tmp_path: Path,
) -> None:
    reads = [_pages(2, [_job()]) for _ in range(5)]
    done, calls, work = _execute(tmp_path, reads, [_artifacts()])
    assert done.returncode == 1
    assert "host_outcome=unknown" in done.stderr
    assert calls == [JOBS_CALL, "sleep 2", JOBS_CALL, "sleep 2", JOBS_CALL, "sleep 2", JOBS_CALL,
                     "sleep 2", JOBS_CALL, ARTIFACTS_CALL, ZIP_CALL]
    assert json.loads((work / "jobs.json").read_text(encoding="utf-8")) == {
        "total_count": 2, "jobs": [_job()]}


def test_artifacts_divergente_em_cinco_leituras_chega_ao_consumidor_sem_baixar_zip(
    tmp_path: Path,
) -> None:
    reads = [{"total_count": 1, "artifacts": []} for _ in range(5)]
    done, calls, work = _execute(tmp_path, [_pages(1, [_job()])], reads)
    assert done.returncode == 1
    assert "host_outcome=unknown" in done.stderr
    assert calls == [JOBS_CALL, ARTIFACTS_CALL, "sleep 2", ARTIFACTS_CALL, "sleep 2",
                     ARTIFACTS_CALL, "sleep 2", ARTIFACTS_CALL, "sleep 2", ARTIFACTS_CALL]
    assert (work / "handoff.zip").read_bytes() == b""


def test_mais_de_cem_jobs_recusa_sem_reler(tmp_path: Path) -> None:
    jobs = [_job()] + [dict(_job(), name=f"filler-{n}") for n in range(99)]
    done, calls, _ = _execute(tmp_path, [_pages(101, jobs)], [_artifacts()])
    assert done.returncode == 1
    assert "host_outcome=unknown" in done.stderr
    assert calls == [JOBS_CALL, ARTIFACTS_CALL, ZIP_CALL]
