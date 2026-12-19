"""Runner da matriz MIG-015: descoberta, falha, hash, skip só Stripe, GAP e JSON imutável."""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest

from scripts.acceptance_catalog import (
    CASES,
    REQUIRED_CASE_IDS,
    Case,
    Step,
    command_step,
    pytest_step,
)
from scripts.run_acceptance_matrix import (
    AcceptanceCaseResult,
    AcceptanceMatrixResult,
    Catalog,
    CatalogError,
    GitReader,
    GitState,
    StepOutcome,
    discover_cases,
    git_state,
    main,
)

ROOT = Path(__file__).resolve().parents[2]
COMMIT = "a" * 40
_ARCHIVED_TARGETS = (
    "tests/acceptance/test_retained_sources_aws.py", "apps/data_processor/tests/migration/",
)
_JUNIT = (
    '<testsuites><testsuite name="s" tests="{tests}" failures="{failures}" errors="0" '
    'skipped="{skipped}"/></testsuites>'
)


@dataclass
class _Executor:
    outcomes: dict[str, tuple[int, int, int, int]] = field(default_factory=dict)
    calls: list[str] = field(default_factory=list)
    write_junit: bool = True
    junit_body: str | None = None

    def __call__(self, step: Step, junit: Path, basetemp: Path) -> StepOutcome:
        target = step.argv[-1]
        self.calls.append(target)
        code, tests, failures, skipped = self.outcomes.get(target, (0, 1, 0, 0))
        body = _JUNIT.format(tests=tests, failures=failures, skipped=skipped)
        if step.junit and self.write_junit:
            junit.write_text(self.junit_body or body, encoding="utf-8")
        return StepOutcome(code, f"saida alvo={target}\n")


def _git(head: str = COMMIT, dirty: tuple[str, ...] = (), tracked: bool = False) -> GitReader:
    return lambda _root, _evidence: GitState(head, dirty, tracked)


def _repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    for name in ("test_a.py", "test_b.py", "test_stripe.py"):
        path = root / "tests" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("def test_caso():\n    assert True\n", encoding="utf-8")
    return root


def _suite(case_id: str, target: str = "tests/test_a.py", stripe: bool = False) -> Case:
    return Case(case_id, "requisito", steps=(pytest_step(target),), stripe=stripe)


def _catalog(root: Path, *cases: Case, required: tuple[str, ...] | None = None) -> Catalog:
    ids = tuple(case.case_id for case in cases)
    return Catalog(tuple(cases), ids if required is None else required, root)


def _argv(tmp_path: Path, billing: str = "disabled") -> list[str]:
    return [
        "--commit", COMMIT, "--profile", "aws", "--billing", billing,
        "--evidence-dir", str(tmp_path / "evidence"),
    ]


def _run(
    tmp_path: Path, catalog: Catalog, executor: _Executor, billing: str = "disabled",
) -> int:
    return main(_argv(tmp_path, billing), catalog, executor, _git())


def _matrix_path(tmp_path: Path) -> Path:
    [path] = (tmp_path / "evidence").glob("*/acceptance-matrix.json")
    return path


def _matrix(tmp_path: Path) -> dict[str, object]:
    return json.loads(_matrix_path(tmp_path).read_text(encoding="utf-8"))


def _statuses(tmp_path: Path) -> dict[str, str]:
    cases = _matrix(tmp_path)["cases"]
    assert isinstance(cases, list)
    return {case["case_id"]: case["status"] for case in cases}


def test_descobre_casos_em_ordem_deterministica_pelo_id(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    cases = (_suite("z.caso"), _suite("a.caso", "tests/test_b.py"), _suite("m.caso"))
    executor = _Executor()

    assert [case.case_id for case in discover_cases(cases, ("a.caso",), root)] == [
        "a.caso", "m.caso", "z.caso",
    ]
    assert _run(tmp_path, _catalog(root, *cases), executor) == 0
    assert list(_statuses(tmp_path)) == ["a.caso", "m.caso", "z.caso"]
    assert executor.calls == ["tests/test_b.py", "tests/test_a.py", "tests/test_a.py"]


def test_rejeita_caso_obrigatorio_ausente_do_catalogo(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("a.caso"), required=("a.caso", "b.caso"))

    with pytest.raises(CatalogError, match=re.escape("case_missing case_id=b.caso")):
        discover_cases(catalog.cases, catalog.required, root)
    assert _run(tmp_path, catalog, _Executor()) == 2
    assert not (tmp_path / "evidence").exists()


def test_rejeita_id_de_caso_duplicado(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("a.caso"), _suite("a.caso", "tests/test_b.py"))

    with pytest.raises(CatalogError, match=re.escape("case_duplicated case_id=a.caso")):
        discover_cases(catalog.cases, catalog.required, root)
    assert _run(tmp_path, catalog, _Executor()) == 2


@pytest.mark.parametrize(
    ("target", "code"),
    [
        ("tests/test_inexistente.py", "suite_missing"),
        ("tests/test_a.py::test_renomeado", "test_missing"),
        ("tests/test_a.py::test_renomeado[sihd]", "test_missing"),
    ],
)
def test_rejeita_suite_ou_teste_ausente(tmp_path: Path, target: str, code: str) -> None:
    root = _repo(tmp_path)

    with pytest.raises(CatalogError, match=re.escape(f"{code} case_id=a.caso")):
        discover_cases((_suite("a.caso", target),), ("a.caso",), root)


def test_aceita_node_id_parametrizado_existente(tmp_path: Path) -> None:
    root = _repo(tmp_path)

    found = discover_cases((_suite("a.caso", "tests/test_a.py::test_caso[sia]"),), (), root)

    assert [case.case_id for case in found] == ["a.caso"]


def test_caso_falho_sai_com_1_e_marca_fail(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("a.caso"), _suite("b.caso", "tests/test_b.py"))
    executor = _Executor({"tests/test_b.py": (1, 1, 1, 0)})

    assert _run(tmp_path, catalog, executor) == 1
    assert _statuses(tmp_path) == {"a.caso": "PASS", "b.caso": "FAIL"}
    assert _matrix(tmp_path)["releasable"] is False


def test_matriz_toda_verde_sai_com_0(tmp_path: Path) -> None:
    root = _repo(tmp_path)

    assert _run(tmp_path, _catalog(root, _suite("a.caso")), _Executor()) == 0
    matrix = _matrix(tmp_path)
    assert (matrix["releasable"], matrix["profile"], matrix["commit_sha"]) == (True, "aws", COMMIT)
    assert matrix["billing"] == "disabled"


@pytest.mark.parametrize(
    ("outcome", "write_junit"),
    [((0, 1, 0, 1), True), ((0, 0, 0, 0), True), ((0, 1, 0, 0), False)],
    ids=["skip", "sem_testes", "sem_junit"],
)
def test_suite_com_skip_sem_testes_ou_sem_junit_falha_o_caso(
    tmp_path: Path, outcome: tuple[int, int, int, int], write_junit: bool,
) -> None:
    root = _repo(tmp_path)
    executor = _Executor({"tests/test_a.py": outcome}, write_junit=write_junit)

    assert _run(tmp_path, _catalog(root, _suite("a.caso")), executor) == 1
    assert _statuses(tmp_path) == {"a.caso": "FAIL"}


def test_passo_de_comando_e_julgado_pelo_exit_code(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    scanner = command_step("python", "tests/test_a.py", paths=("tests/test_a.py",))
    catalog = _catalog(root, Case("a.caso", "requisito", steps=(scanner,)))
    executor = _Executor({"tests/test_a.py": (1, 0, 0, 0)})

    assert _run(tmp_path, catalog, executor) == 1
    assert _statuses(tmp_path) == {"a.caso": "FAIL"}


def test_evidencia_e_o_sha256_do_log_do_caso(tmp_path: Path) -> None:
    root = _repo(tmp_path)

    assert _run(tmp_path, _catalog(root, _suite("a.caso")), _Executor()) == 0

    [case] = _matrix(tmp_path)["cases"]  # type: ignore[misc]
    log = _matrix_path(tmp_path).parent / case["log"]
    body = log.read_bytes()
    assert case["evidence_sha256"] == hashlib.sha256(body).hexdigest()
    assert b"saida alvo=tests/test_a.py" in body
    assert b"junit_sha256=" in body
    assert case["dependency_commit"] == COMMIT
    assert case["duration_ms"] >= 0


def test_stdout_publica_o_sha256_do_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)

    assert _run(tmp_path, _catalog(root, _suite("a.caso")), _Executor()) == 0

    digest = hashlib.sha256(_matrix_path(tmp_path).read_bytes()).hexdigest()
    assert f"sha256={digest}" in capsys.readouterr().out


def test_stripe_desligado_vira_skip_not_released_sem_executar(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(
        root, _suite("a.caso"), _suite("billing.stripe", "tests/test_stripe.py", stripe=True),
    )
    executor = _Executor()

    assert _run(tmp_path, catalog, executor) == 0
    assert _statuses(tmp_path) == {"a.caso": "PASS", "billing.stripe": "SKIP_NOT_RELEASED"}
    assert executor.calls == ["tests/test_a.py"]


def test_stripe_ligado_executa_a_suite_do_stripe(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("billing.stripe", "tests/test_stripe.py", stripe=True))
    executor = _Executor({"tests/test_stripe.py": (1, 1, 1, 0)})

    assert _run(tmp_path, catalog, executor, billing="stripe") == 1
    assert _statuses(tmp_path) == {"billing.stripe": "FAIL"}
    assert executor.calls == ["tests/test_stripe.py"]


def test_caso_stripe_sem_suite_e_rejeitado(tmp_path: Path) -> None:
    root = _repo(tmp_path)

    with pytest.raises(CatalogError, match=re.escape("case_without_suite case_id=billing.stripe")):
        discover_cases((Case("billing.stripe", "requisito", stripe=True),), (), root)


@pytest.mark.parametrize("justification", ["", "   "])
def test_gap_exige_justificativa(tmp_path: Path, justification: str) -> None:
    root = _repo(tmp_path)

    with pytest.raises(CatalogError, match=re.escape("gap_without_justification case_id=a.caso")):
        discover_cases((Case("a.caso", "requisito", gap=justification),), (), root)
    with pytest.raises(ValueError, match=re.escape("gap_without_justification case_id=a.caso")):
        AcceptanceCaseResult("aws", "a.caso", COMMIT, "GAP", "0" * 64, 0, justification)


def test_gap_nao_convive_com_suite(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    case = Case("a.caso", "requisito", steps=(pytest_step("tests/test_a.py"),), gap="motivo")

    with pytest.raises(CatalogError, match=re.escape("gap_with_suite case_id=a.caso")):
        discover_cases((case,), (), root)


def test_gap_com_justificativa_fica_registrado_e_mantem_releasable(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("a.caso"), Case("b.caso", "requisito", gap="sem mecanismo"))
    executor = _Executor()

    assert _run(tmp_path, catalog, executor) == 0
    matrix = _matrix(tmp_path)
    cases = matrix["cases"]
    assert isinstance(cases, list)
    gap = next(case for case in cases if case["case_id"] == "b.caso")
    assert (gap["status"], gap["justification"]) == ("GAP", "sem mecanismo")
    assert b"sem mecanismo" in (_matrix_path(tmp_path).parent / gap["log"]).read_bytes()
    assert matrix["releasable"] is True
    assert executor.calls == ["tests/test_a.py"]


def test_json_imutavel_nao_sobrescreve_evidencia_existente(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("a.caso"))
    assert _run(tmp_path, catalog, _Executor()) == 0
    path = _matrix_path(tmp_path)
    before = path.read_bytes()

    assert _run(tmp_path, catalog, _Executor({"tests/test_a.py": (1, 1, 1, 0)})) == 2

    assert path.read_bytes() == before
    assert stat.S_IMODE(path.stat().st_mode) & 0o222 == 0


def test_rejeita_commit_diferente_do_head(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = _catalog(root, _suite("a.caso"))

    assert main(_argv(tmp_path), catalog, _Executor(), _git("b" * 40)) == 2
    assert not (tmp_path / "evidence").exists()


@pytest.mark.parametrize(
    ("state", "key"),
    [
        (GitState(COMMIT, ("conftest.py",), False), "acceptance_matrix=dirty_tree entries=1"),
        (GitState(COMMIT, (), True), "acceptance_matrix=evidence_inside_checkout"),
    ],
    ids=["arvore_suja", "evidencia_rastreada"],
)
def test_rejeita_arvore_suja_ou_evidencia_rastreada_antes_de_gravar(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], state: GitState, key: str,
) -> None:
    catalog = _catalog(_repo(tmp_path), _suite("a.caso"))
    executor = _Executor()

    assert main(_argv(tmp_path), catalog, executor, lambda _root, _evidence: state) == 2
    assert key in capsys.readouterr().err
    assert not (tmp_path / "evidence").exists()
    assert executor.calls == []


def _git_cli(root: Path, *args: str) -> str:
    git = shutil.which("git")
    assert git is not None
    done = subprocess.run(
        [git, "-c", "user.name=t", "-c", "user.email=t@example.invalid",
         "-c", "commit.gpgsign=false", *args],
        cwd=root, capture_output=True, text=True, check=True,
    )
    return done.stdout.strip()


@pytest.fixture
def git_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    root = tmp_path / "checkout"
    root.mkdir()
    _git_cli(root, "init", "-q")
    (root / ".gitignore").write_text(".artifacts/\n", encoding="utf-8")
    (root / "modulo.py").write_text("VALOR = 1\n", encoding="utf-8")
    _git_cli(root, "add", ".gitignore", "modulo.py")
    _git_cli(root, "commit", "-q", "-m", "base")
    return root


def test_leitor_git_real_ve_head_arquivo_solto_e_arquivo_modificado(
    git_repo: Path, tmp_path: Path,
) -> None:
    outside = tmp_path / "fora"
    clean = git_state(git_repo, outside)
    (git_repo / "conftest.py").write_text("", encoding="utf-8")
    loose = git_state(git_repo, outside)
    (git_repo / "modulo.py").write_text("VALOR = 2\n", encoding="utf-8")
    edited = git_state(git_repo, outside)

    assert clean == GitState(_git_cli(git_repo, "rev-parse", "HEAD"), (), False)
    assert loose.dirty == ("conftest.py",)
    assert edited.dirty == ("modulo.py", "conftest.py")


def test_leitor_git_real_so_aceita_evidencia_fora_do_checkout_ou_ignorada(
    git_repo: Path, tmp_path: Path,
) -> None:
    exposed = git_state(git_repo, git_repo / "evidencia")
    ignored = git_state(git_repo, git_repo / ".artifacts" / "acceptance")
    outside = git_state(git_repo, tmp_path / "fora")

    assert (exposed.evidence_tracked, ignored.evidence_tracked) == (True, False)
    assert outside.evidence_tracked is False


@pytest.mark.parametrize(
    ("flag", "value"),
    [("--profile", "local"), ("--profile", "all"), ("--billing", "shadow"), ("--commit", "abc")],
)
def test_interface_aceita_so_aws_billing_valido_e_sha_completo(
    tmp_path: Path, flag: str, value: str,
) -> None:
    values = {"--commit": COMMIT, "--profile": "aws", "--billing": "disabled"} | {flag: value}
    argv = [item for pair in values.items() for item in pair]
    argv += ["--evidence-dir", str(tmp_path / "evidence")]

    with pytest.raises(SystemExit) as raised:
        main(argv, _catalog(_repo(tmp_path), _suite("a.caso")), _Executor(), _git())
    assert raised.value.code == 2


def _result(*statuses: str) -> AcceptanceMatrixResult:
    cases = tuple(
        AcceptanceCaseResult(
            "aws", f"billing.c{index}" if status == "SKIP_NOT_RELEASED" else f"c{index}",
            COMMIT, status, "0" * 64, 1,  # type: ignore[arg-type]
            "motivo" if status == "GAP" else None,
        )
        for index, status in enumerate(statuses)
    )
    return AcceptanceMatrixResult(COMMIT, ("cnes",), cases)


def test_releasable_exige_zero_fail_e_ao_menos_um_caso() -> None:
    assert _result("PASS", "GAP", "SKIP_NOT_RELEASED").releasable is True
    assert _result("PASS", "FAIL").releasable is False
    assert _result().releasable is False


def test_pytest_step_monta_argv_com_marker_plugin_e_alvos() -> None:
    step = pytest_step(
        "tests/x.py::test_a", "tests/y.py", marker="dynamodb_local", plugin="tests.plugin",
    )

    assert step.argv[:4] == ("uv", "run", "--no-build", "pytest")
    assert step.argv[-4:] == ("-p", "tests.plugin", "tests/x.py::test_a", "tests/y.py")
    assert step.argv[step.argv.index("-m"):step.argv.index("-m") + 2] == ("-m", "dynamodb_local")
    assert step.paths == ("tests/x.py", "tests/y.py")
    assert step.junit is True


def test_catalogo_real_cobre_os_casos_obrigatorios_com_suites_existentes() -> None:
    cases = discover_cases(CASES, REQUIRED_CASE_IDS, ROOT)

    assert {case.case_id for case in cases} == set(REQUIRED_CASE_IDS)
    assert [case.case_id for case in cases if case.stripe] == ["billing.stripe"]
    assert {case.case_id for case in cases if case.gap is not None} == {
        "aws.backup-restore", "aws.step-functions-execution",
    }


def test_catalogo_nao_executa_a_matriz_mig015_arquivada() -> None:
    targets = [arg for case in CASES for step in case.steps for arg in step.argv]

    assert [case_id for case_id in REQUIRED_CASE_IDS if case_id.startswith("sources.")] == []
    assert [target for target in targets if target.startswith(_ARCHIVED_TARGETS)] == []



def test_junit_truncado_vira_fail_sem_excecao(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    executor = _Executor(junit_body='<testsuites><testsuite name="s" tests="1"')

    assert _run(tmp_path, _catalog(root, _suite("a.caso")), executor) == 1

    [case] = _matrix(tmp_path)["cases"]  # type: ignore[misc]
    assert case["status"] == "FAIL"
    assert b"junit=malformed" in (_matrix_path(tmp_path).parent / case["log"]).read_bytes()


@pytest.mark.parametrize(
    "case_id", [case_id for case_id in REQUIRED_CASE_IDS if not case_id.startswith("billing.")],
)
def test_skip_not_released_so_vale_para_caso_billing(tmp_path: Path, case_id: str) -> None:
    root = _repo(tmp_path)
    stripe = Case(case_id, "requisito", steps=(pytest_step("tests/test_stripe.py"),), stripe=True)

    with pytest.raises(ValueError, match=re.escape(f"skip_outside_billing case_id={case_id}")):
        AcceptanceCaseResult("aws", case_id, COMMIT, "SKIP_NOT_RELEASED", "0" * 64, 0)
    with pytest.raises(CatalogError, match=re.escape(f"stripe_outside_billing case_id={case_id}")):
        discover_cases((stripe,), (), root)


def test_matriz_com_ids_reais_so_pula_billing_com_stripe_desligado(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    cases = tuple(
        case if case.gap is not None else replace(case, steps=(pytest_step("tests/test_a.py"),))
        for case in CASES
    )
    executor = _Executor()

    assert _run(tmp_path, Catalog(cases, REQUIRED_CASE_IDS, root), executor) == 0

    statuses = _statuses(tmp_path)
    executed = [case.case_id for case in cases if case.gap is None and not case.stripe]
    assert {key for key, value in statuses.items() if value == "SKIP_NOT_RELEASED"} == {
        "billing.stripe",
    }
    assert {key for key, value in statuses.items() if value == "PASS"} == set(executed)
    assert len(executor.calls) == len(executed)
