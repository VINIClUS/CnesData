"""Comportamento temporal do gate Bash e propagação de falhas."""

import re
import subprocess
import sys
from pathlib import Path

from ._python_gate_timeout_testing import TIME_SCALE, GateRun, run_gate

_PREPARED = (
    "openapi:complete",
    "contracts:complete",
    "ruff:complete",
    "ruff:complete",
    "pyright:complete",
    "quality:complete",
)
_PACKAGES_MARKERS = "not bigquery and not e2e and not stress and not soak and not spike"
_APPS_MARKERS = (
    "not integration and not bigquery and not e2e and not stress and not soak and not spike "
    "and not windows_only"
)
_ROOT_MARKERS = (
    "not integration and not e2e and not stress and not soak and not spike "
    "and not windows_only and not s3_integration and not dynamodb_local and not floci "
    "and not race and not chaos and not negative"
)
_ROOT_IGNORED = (
    "tests/perf",
    "tests/e2e",
    "tests/api_fuzz",
    "tests/deploy",
    "tests/differential",
    "tests/model",
    "tests/production",
    "tests/quality",
    "tests/integration/aws_capability",
    "tests/integration/billing",
    "tests/acceptance/test_no_legacy_runtime.py",
    "tests/scripts/test_ci_aws_runtime.py",
    "tests/scripts/test_ci_billing.py",
    "tests/scripts/test_ci_deploy_admission.py",
    "tests/scripts/test_ci_floci.py",
    "tests/scripts/test_ci_migrated_gates.py",
    "tests/scripts/test_ci_opentofu_runner.py",
    "tests/scripts/test_ci_python_gate_timeout.py",
)
_COMPLETE = (("packages", 0), ("apps", 0), ("root", 0))
_CLOCK_TOLERANCE = 2.0  # Integer clock resolution plus process scheduling allowance.


def _preparacao_e_trap_funcionaram(result: GateRun) -> None:
    assert result.events[: len(_PREPARED)] == _PREPARED
    assert len(result.temporary_outputs) == 2
    assert all(not Path(output).exists() for output in result.temporary_outputs)
    assert result.surviving_pids == ()


def _assert_phase_diagnostics(
    result: GateRun,
    expected: tuple[tuple[str, int], ...],
) -> None:
    rows = [
        dict(field.split("=", 1) for field in line.split() if "=" in field)
        for line in result.stdout.splitlines()
    ]
    diagnostics = [row for row in rows if row.get("phase") in {"packages", "apps", "root"}]
    assert [(row.get("phase"), row.get("event")) for row in diagnostics] == [
        (phase, event) for phase, _ in expected for event in ("start", "end")
    ]
    for index, (phase, status) in enumerate(expected):
        start, end = diagnostics[index * 2 : index * 2 + 2]
        _assert_observed_phase_clocks(result, phase, start, end)
        assert int(end["external_rc"]) == status
        boundary = [row for row in rows if row.get("boundary_phase") == phase]
        assert rows.index(start) < rows.index(boundary[0])
        assert rows.index(boundary[-1]) < rows.index(end)


def _assert_observed_phase_clocks(
    result: GateRun,
    phase: str,
    start: dict[str, str],
    end: dict[str, str],
) -> None:
    for row in (start, end):
        assert re.fullmatch(r"\d+(?:\.\d+)?", row.get("timestamp", ""))
    assert re.fullmatch(r"\d+(?:\.\d+)?", end.get("elapsed", ""))
    started, ended, elapsed = (
        float(start["timestamp"]),
        float(end["timestamp"]),
        float(end["elapsed"]),
    )
    wall_start, wall_end = result.wall_bounds
    observed = dict(result.phase_durations)[phase]
    assert wall_start - _CLOCK_TOLERANCE <= started <= ended <= wall_end + _CLOCK_TOLERANCE
    assert elapsed >= 0
    assert abs(elapsed - observed) <= _CLOCK_TOLERANCE
    assert abs((ended - started) - elapsed) <= _CLOCK_TOLERANCE
    if observed > _CLOCK_TOLERANCE:
        assert ended > started
        assert elapsed > 0


def test_suite_finita_de_520_segundos_conclui_e_executa_apps(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "finite")
    _preparacao_e_trap_funcionaram(result)
    assert not result.deadline_expired
    assert result.returncode == 0
    assert result.events == (
        *_PREPARED,
        "packages:start",
        "packages:complete",
        "apps:start",
        "apps:complete",
        "root:start",
        "root:complete",
    )
    assert set(result.reports) == {"coverage-packages.xml", "coverage-apps.xml"}
    _assert_phase_diagnostics(result, _COMPLETE)


def test_resumo_e_cobertura_antes_de_600_nao_interrompem_cauda_finita(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "finite_tail")
    _preparacao_e_trap_funcionaram(result)
    assert not result.deadline_expired
    assert result.events[:11] == (
        *_PREPARED,
        "packages:start",
        "packages:work",
        "packages:summary",
        "packages:coverage",
        "packages:tail",
    )
    assert "coverage-packages.xml" in result.reports
    assert result.returncode == 0, f"events={result.events} reports={result.reports}"
    assert result.events[11:] == (
        "packages:process_exit",
        "packages:complete",
        "apps:start",
        "apps:complete",
        "root:start",
        "root:complete",
    )
    assert "packages:int" not in result.events
    assert set(result.reports) == {"coverage-packages.xml", "coverage-apps.xml"}
    assert 650 * TIME_SCALE <= result.elapsed < 800 * TIME_SCALE + 2
    _assert_phase_diagnostics(result, _COMPLETE)


def test_suite_de_pacotes_sem_fim_recebe_int_e_impede_apps(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "packages_hang")
    assert not result.deadline_expired
    _preparacao_e_trap_funcionaram(result)
    assert result.returncode == 124
    assert 850 * TIME_SCALE <= result.elapsed < 1000 * TIME_SCALE + 2
    assert len(result.timeout_argv) == 1
    assert result.timeout_argv[0][:2] == ("--signal=INT", "900")
    assert "packages:start" in result.events
    assert "packages:int" in result.events
    assert "packages:complete" not in result.events
    assert "apps:start" not in result.events
    assert result.reports == ()
    _assert_phase_diagnostics(result, (("packages", 124),))


def test_suite_de_apps_sem_fim_permanece_interrompida(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "apps_hang")
    assert not result.deadline_expired
    _preparacao_e_trap_funcionaram(result)
    assert result.returncode == 124
    assert 270 * TIME_SCALE <= result.elapsed < 400 * TIME_SCALE + 2
    assert [args[:2] for args in result.timeout_argv] == [
        ("--signal=INT", "900"),
        ("--signal=INT", "300"),
    ]
    assert "packages:complete" in result.events
    assert "apps:start" in result.events
    assert "apps:int" in result.events
    assert "apps:complete" not in result.events
    assert "root:start" not in result.events
    assert result.reports == ("coverage-packages.xml",)
    _assert_phase_diagnostics(result, (("packages", 0), ("apps", 124)))


def test_suite_da_raiz_sem_fim_recebe_int(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "root_hang")
    _preparacao_e_trap_funcionaram(result)
    assert not result.deadline_expired
    assert result.returncode == 124
    assert result.timeout_argv[-1][:2] == ("--signal=INT", "300")
    assert "root:int" in result.events
    assert "root:complete" not in result.events
    _assert_phase_diagnostics(result, (("packages", 0), ("apps", 0), ("root", 124)))


def test_falha_de_pytest_da_raiz_propaga(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "root_fail")
    _preparacao_e_trap_funcionaram(result)
    assert not result.deadline_expired
    assert result.returncode == 7
    assert result.events[-2:] == ("root:start", "root:failure")
    _assert_phase_diagnostics(result, (("packages", 0), ("apps", 0), ("root", 7)))


def test_falha_de_pytest_de_pacotes_propaga_sem_executar_apps(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "packages_fail")
    _preparacao_e_trap_funcionaram(result)
    assert not result.deadline_expired
    assert result.returncode == 7
    assert result.events == (*_PREPARED, "packages:start", "packages:failure")
    assert result.reports == ()
    _assert_phase_diagnostics(result, (("packages", 7),))


def test_falha_de_check_de_qualidade_interrompe_antes_do_pytest(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "quality_fail")
    assert not result.deadline_expired
    assert result.returncode == 1
    assert result.events == (*_PREPARED[:-1], "quality:failure")
    assert result.pytest_argv == ()
    assert "quality_checks_failed" in result.stdout
    assert all(not Path(output).exists() for output in result.temporary_outputs)


def test_fases_preservam_selecao_cobertura_e_motivos_de_skip(tmp_path: Path) -> None:
    result = run_gate(tmp_path, "selection")
    _preparacao_e_trap_funcionaram(result)
    assert result.returncode == 0
    assert not result.deadline_expired
    selections = (
        (
            ["packages/cnes_domain", "packages/cnes_infra"],
            _PACKAGES_MARKERS,
            "pyproject.toml",
            "coverage-packages.xml",
        ),
        (["apps/"], _APPS_MARKERS, ".coveragerc", "coverage-apps.xml"),
    )
    assert len(result.pytest_argv) == 3
    _assert_root_selection(result.pytest_argv[2])
    _assert_real_pytest_skip_reason(tmp_path, result.pytest_argv[0])
    for args, selection in zip(result.pytest_argv[:2], selections, strict=True):
        paths, markers, config, report = selection
        assert list(args[: 4 + len(paths)]) == ["run", "--no-build", "pytest", *paths, "-m"]
        assert " ".join(args[args.index("-m") + 1].split()) == markers
        assert "--cov" in args
        assert f"--cov-config={config}" in args
        assert "--cov-report=term-missing" in args
        assert f"--cov-report=xml:{report}" in args
        assert "-rs" in args


def _assert_root_selection(args: tuple[str, ...]) -> None:
    assert list(args[:5]) == ["run", "--no-build", "pytest", "tests", "-m"]
    assert " ".join(args[5].split()) == _ROOT_MARKERS
    ignored = tuple(value.removeprefix("--ignore=") for value in args[6:-1])
    assert ignored == _ROOT_IGNORED
    assert all((Path(__file__).resolve().parents[2] / path).exists() for path in ignored)
    assert args[-1] == "-rs"


def _assert_real_pytest_skip_reason(root: Path, args: tuple[str, ...]) -> None:
    probe = root / "skip_probe"
    probe.mkdir()
    (probe / "pytest.ini").write_text("[pytest]\n")
    (probe / "test_skip.py").write_text(
        'import pytest\n\n@pytest.mark.skip(reason="prerequisite=synthetic_dependency")\n'
        "def test_pre_requisito_ausente():\n    pass\n"
    )
    run = subprocess.run(  # noqa: S603 - trusted Python and owned synthetic pytest fixture
        [
            sys.executable,
            "-I",
            "-B",
            "-m",
            "pytest",
            "-q",
            *(value for value in args if value == "-rs"),
            "-p",
            "no:cacheprovider",
            "-c",
            str(probe / "pytest.ini"),
            f"--rootdir={probe}",
            f"--confcutdir={probe}",
            f"--basetemp={probe}/temp",
            str(probe / "test_skip.py"),
        ],
        cwd=probe,
        text=True,
        capture_output=True,
        timeout=5,
        check=False,
    )
    (root / "skip_probe_stdout.txt").write_text(run.stdout)
    assert run.returncode == 0, run.stderr
    assert "1 skipped" in run.stdout
    assert "test_skip.py:3: prerequisite=synthetic_dependency" in run.stdout
