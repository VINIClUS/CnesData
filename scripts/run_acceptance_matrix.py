"""Runner da matriz final de aceitação MIG-015 (#281): perfil aws, evidência hasheada e imutável.

Uso: uv run python scripts/run_acceptance_matrix.py --commit "$(git rev-parse HEAD)" \
    --profile aws --billing disabled --evidence-dir ~/.cache/acceptance
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from xml.etree import ElementTree

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.acceptance_catalog import (
    CASES,
    REQUIRED_CASE_IDS,
    SOURCE_TYPES,
    Case,
    Step,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

Status = Literal["PASS", "FAIL", "SKIP_NOT_RELEASED", "GAP"]
Billing = Literal["disabled", "stripe"]
REPO_ROOT = Path(__file__).resolve().parents[1]
MATRIX_FILE = "acceptance-matrix.json"
BILLING_PREFIX = "billing."
STEP_TIMEOUT_SECONDS = 1800
_COMMIT = re.compile(r"^[0-9a-f]{40}$")
_TEST_NAME = re.compile(r"^(?P<name>[A-Za-z_]\w*)(?:\[.*\])?$")


@dataclass(frozen=True)
class AcceptanceCaseResult:
    profile: Literal["aws"]
    case_id: str
    dependency_commit: str
    status: Status
    evidence_sha256: str
    duration_ms: int
    justification: str | None = None

    def __post_init__(self) -> None:
        if self.status == "GAP" and not (self.justification or "").strip():
            raise ValueError(f"gap_without_justification case_id={self.case_id}")
        if self.status == "SKIP_NOT_RELEASED" and not self.case_id.startswith(BILLING_PREFIX):
            raise ValueError(f"skip_outside_billing case_id={self.case_id}")


@dataclass(frozen=True)
class AcceptanceMatrixResult:
    commit_sha: str
    source_types: tuple[str, ...]
    cases: tuple[AcceptanceCaseResult, ...]

    @property
    def releasable(self) -> bool:
        statuses = {case.status for case in self.cases}
        return "PASS" in statuses and "FAIL" not in statuses


@dataclass(frozen=True, slots=True)
class Catalog:
    cases: tuple[Case, ...]
    required: tuple[str, ...]
    root: Path


@dataclass(frozen=True, slots=True)
class StepOutcome:
    returncode: int
    output: str


@dataclass(frozen=True, slots=True)
class MatrixRequest:
    commit: str
    billing: Billing
    evidence_dir: Path


@dataclass(frozen=True, slots=True)
class GitState:
    head: str
    dirty: tuple[str, ...]
    evidence_tracked: bool


@dataclass(frozen=True, slots=True)
class _Context:
    commit: str
    billing: Billing
    run_dir: Path
    work_dir: Path
    execute: Executor


type Executor = Callable[[Step, Path, Path], StepOutcome]
type GitReader = Callable[[Path, Path], GitState]


class CatalogError(ValueError):
    pass


class EvidenceError(RuntimeError):
    pass


DEFAULT_CATALOG = Catalog(CASES, REQUIRED_CASE_IDS, REPO_ROOT)


def _missing_test(root: Path, target: str) -> bool:
    path, _, node = target.partition("::")
    match = _TEST_NAME.fullmatch(node)
    if match is None:
        return True
    text = (root / path).read_text(encoding="utf-8")
    return re.search(rf"^def {match['name']}\(", text, re.MULTILINE) is None


def _validate_suites(case: Case, root: Path) -> None:
    for step in case.steps:
        absent = [path for path in step.paths if not (root / path).exists()]
        if absent:
            raise CatalogError(f"suite_missing case_id={case.case_id} path={absent[0]}")
        nodes = [arg for arg in step.argv if "::" in arg and _missing_test(root, arg)]
        if nodes:
            raise CatalogError(f"test_missing case_id={case.case_id} node={nodes[0]}")


def _validate_case(case: Case, root: Path) -> None:
    if case.gap is not None and not case.gap.strip():
        raise CatalogError(f"gap_without_justification case_id={case.case_id}")
    if case.gap is not None and (case.steps or case.stripe):
        raise CatalogError(f"gap_with_suite case_id={case.case_id}")
    if case.gap is None and not case.steps:
        raise CatalogError(f"case_without_suite case_id={case.case_id}")
    if case.stripe and not case.case_id.startswith(BILLING_PREFIX):
        raise CatalogError(f"stripe_outside_billing case_id={case.case_id}")
    _validate_suites(case, root)


def discover_cases(
    cases: Sequence[Case],
    required: Sequence[str],
    root: Path,
) -> tuple[Case, ...]:
    """Args: cases: catálogo; required: IDs obrigatórios; root: raiz do repositório.
    Returns: Casos validados em ordem determinística de case_id.
    Raises: CatalogError: caso ausente/duplicado, suíte ou teste inexistente, GAP inválido.
    """
    ids = [case.case_id for case in cases]
    duplicated = sorted({case_id for case_id in ids if ids.count(case_id) > 1})
    if duplicated:
        raise CatalogError(f"case_duplicated case_id={duplicated[0]}")
    missing = sorted(set(required) - set(ids))
    if missing:
        raise CatalogError(f"case_missing case_id={missing[0]}")
    for case in cases:
        _validate_case(case, root)
    return tuple(sorted(cases, key=lambda case: case.case_id))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _junit_verdict(junit: Path) -> tuple[bool, str]:
    if not junit.is_file():
        return False, "junit=missing"
    try:
        root = ElementTree.parse(junit).getroot()  # noqa: S314 -- written by this run's pytest
    except ElementTree.ParseError:
        return False, f"junit=malformed junit_sha256={_sha256(junit)}"
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    counts = {
        name: sum(int(suite.get(name, "0")) for suite in suites)
        for name in ("tests", "failures", "errors", "skipped")
    }
    summary = " ".join(f"{name}={value}" for name, value in counts.items())
    passed = counts["tests"] > 0 and counts["failures"] + counts["errors"] + counts["skipped"] == 0
    return passed, f"{summary} junit_sha256={_sha256(junit)}"


def _run_step(case: Case, index: int, step: Step, context: _Context) -> tuple[bool, str]:
    junit = context.run_dir / "cases" / f"{case.case_id}-{index}.xml"
    outcome = context.execute(step, junit, context.work_dir / f"{case.case_id}-{index}")
    passed, summary = outcome.returncode == 0, ""
    if step.junit:
        junit_passed, summary = _junit_verdict(junit)
        passed = passed and junit_passed
    header = f"step={index} argv={' '.join(step.argv)} returncode={outcome.returncode} {summary}"
    return passed, f"{header.rstrip()} verdict={'PASS' if passed else 'FAIL'}\n{outcome.output}"


def _case_body(case: Case, context: _Context) -> tuple[Status, str]:
    if case.gap is not None:
        return "GAP", f"status=GAP\njustification={case.gap}\n"
    if case.stripe and context.billing == "disabled":
        return "SKIP_NOT_RELEASED", "status=SKIP_NOT_RELEASED billing=disabled\n"
    results = [_run_step(case, index, step, context) for index, step in enumerate(case.steps)]
    status: Status = "PASS" if all(passed for passed, _ in results) else "FAIL"
    return status, "".join(text for _, text in results) + f"status={status}\n"


def _run_case(case: Case, context: _Context) -> AcceptanceCaseResult:
    started = time.monotonic()
    status, body = _case_body(case, context)
    log = context.run_dir / "cases" / f"{case.case_id}.log"
    log.write_text(f"case_id={case.case_id} requirement={case.requirement}\n{body}", "utf-8")
    log.chmod(0o444)
    sys.stdout.write(f"acceptance_case case_id={case.case_id} status={status}\n")
    return AcceptanceCaseResult(
        profile="aws",
        case_id=case.case_id,
        dependency_commit=context.commit,
        status=status,
        evidence_sha256=_sha256(log),
        duration_ms=int((time.monotonic() - started) * 1000),
        justification=case.gap,
    )


def _write_matrix(result: AcceptanceMatrixResult, context: _Context) -> Path:
    payload = {
        "schema_version": 1,
        "issue": 281,
        "profile": "aws",
        "billing": context.billing,
        "commit_sha": result.commit_sha,
        "source_types": list(result.source_types),
        "releasable": result.releasable,
        "generated_at": datetime.now(UTC).isoformat(),
        "cases": [asdict(case) | {"log": f"cases/{case.case_id}.log"} for case in result.cases],
    }
    path = context.run_dir / MATRIX_FILE
    with path.open("x", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n")
    path.chmod(0o444)
    return path


def run_matrix(
    request: MatrixRequest,
    cases: Sequence[Case],
    execute: Executor,
) -> AcceptanceMatrixResult:
    """Args: request: commit, billing e diretório de evidência; cases: validados; executor.
    Returns: Resultado da matriz, já gravado em JSON imutável no diretório da execução.
    Raises: EvidenceError: evidência desta execução já existe.
    """
    commit, billing = request.commit, request.billing
    run_dir = request.evidence_dir / f"{commit[:12]}-aws-{billing}"
    request.evidence_dir.mkdir(parents=True, exist_ok=True)
    try:
        (run_dir / "cases").mkdir(parents=True, exist_ok=False)
    except FileExistsError as error:
        raise EvidenceError(f"evidence_exists path={run_dir}") from error
    work_dir = Path(tempfile.mkdtemp(prefix="acceptance-work-"))
    context = _Context(commit, billing, run_dir, work_dir, execute)
    try:
        results = tuple(_run_case(case, context) for case in cases)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
    result = AcceptanceMatrixResult(commit, SOURCE_TYPES, results)
    path = _write_matrix(result, context)
    counts = {
        status: sum(case.status == status for case in results)
        for status in (
            "PASS",
            "FAIL",
            "GAP",
            "SKIP_NOT_RELEASED",
        )
    }
    summary = " ".join(f"{name.lower()}={value}" for name, value in counts.items())
    sys.stdout.write(
        f"acceptance_matrix path={path} sha256={_sha256(path)} "
        f"releasable={str(result.releasable).lower()} {summary}\n"
    )
    return result


def execute_step(step: Step, junit: Path, basetemp: Path) -> StepOutcome:
    """Args: step: passo do catálogo; junit: relatório; basetemp: diretório temporário do passo.
    Returns: Exit code e saída combinada do processo.
    """
    executable = shutil.which(step.argv[0])
    if executable is None:
        return StepOutcome(127, f"executable_missing name={step.argv[0]}\n")
    argv = [executable, *step.argv[1:]]
    if step.junit:
        argv += [f"--junitxml={junit}", f"--basetemp={basetemp}"]
    tmp = basetemp.with_name(f"{basetemp.name}-tmp")
    tmp.mkdir(parents=True, exist_ok=True)
    env = os.environ | dict(step.env) | {"TMPDIR": str(tmp)}
    try:
        done = subprocess.run(
            argv,
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=STEP_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return StepOutcome(124, f"timeout seconds={STEP_TIMEOUT_SECONDS}\n")
    return StepOutcome(done.returncode, done.stdout + done.stderr)


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    git = shutil.which("git")
    if git is None:
        raise EvidenceError("executable_missing name=git")
    return subprocess.run([git, *args], cwd=root, capture_output=True, text=True, check=False)


def _evidence_tracked(root: Path, evidence_dir: Path) -> bool:
    target = evidence_dir.resolve()
    if not target.is_relative_to(root.resolve()):
        return False
    probe = _git(root, "check-ignore", "-q", "--", str(target / MATRIX_FILE))
    return probe.returncode != 0


def git_state(root: Path, evidence_dir: Path) -> GitState:
    """Args: root: raiz do checkout; evidence_dir: destino da evidência.
    Returns: HEAD, entradas do status porcelain e se a evidência cairia em caminho rastreável.
    Raises: EvidenceError: git ausente ou com falha.
    """
    head = _git(root, "rev-parse", "HEAD")
    status = _git(root, "status", "--porcelain", "--untracked-files=normal")
    if head.returncode or status.returncode:
        raise EvidenceError(f"git_failed returncode={head.returncode or status.returncode}")
    dirty = tuple(line[3:] for line in status.stdout.splitlines() if line)
    return GitState(head.stdout.strip(), dirty, _evidence_tracked(root, evidence_dir))


def _commit(value: str) -> str:
    if _COMMIT.fullmatch(value) is None:
        raise argparse.ArgumentTypeError("commit_must_be_full_sha")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True, type=_commit)
    parser.add_argument("--profile", required=True, choices=("aws",))
    parser.add_argument("--billing", required=True, choices=("disabled", "stripe"))
    parser.add_argument("--evidence-dir", required=True, type=Path)
    return parser


def _require_pristine(state: GitState, args: argparse.Namespace) -> None:
    if state.head != args.commit:
        raise EvidenceError(f"commit_mismatch head={state.head} commit={args.commit}")
    if state.dirty:
        raise EvidenceError(f"dirty_tree entries={len(state.dirty)} path={state.dirty[0]}")
    if state.evidence_tracked:
        raise EvidenceError(f"evidence_inside_checkout path={args.evidence_dir}")


def main(
    argv: list[str] | None = None,
    catalog: Catalog = DEFAULT_CATALOG,
    execute: Executor = execute_step,
    git: GitReader = git_state,
) -> int:
    """Args: argv da CLI; catálogo; executor de passos; leitor do estado do git.
    Returns: 0 releasable; 1 algum FAIL ou nenhum PASS; 2 catálogo, árvore, commit ou evidência.
    """
    args = _parser().parse_args(argv)
    try:
        _require_pristine(git(catalog.root, args.evidence_dir), args)
        cases = discover_cases(catalog.cases, catalog.required, catalog.root)
        request = MatrixRequest(args.commit, args.billing, args.evidence_dir)
        result = run_matrix(request, cases, execute)
    except (CatalogError, EvidenceError) as error:
        sys.stderr.write(f"acceptance_matrix={error}\n")
        return 2
    return 0 if result.releasable else 1


if __name__ == "__main__":
    sys.exit(main())
