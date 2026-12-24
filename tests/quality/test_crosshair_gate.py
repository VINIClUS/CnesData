"""Gate 70-crosshair de ponta a ponta (.sh, adapter, ratchet) com CrossHair e pytest falsos."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.quality.adapters.crosshair import (
    RUNTIME_ONLY,
    TARGETS,
    CrosshairError,
    Target,
    checked_targets,
    counterexamples,
    main,
    require_expected,
)

_ROOT = Path(__file__).resolve().parents[2]
_VENV_BIN = Path(sys.executable).parent
_SCRIPT = "scripts/quality/nightly.d/70-crosshair.sh"
_TOOLING = [
    "scripts/__init__.py",
    "scripts/quality/__init__.py",
    "scripts/quality/lib.sh",
    "scripts/quality/ratchet.py",
    "scripts/quality/adapters/__init__.py",
    "scripts/quality/adapters/crosshair.py",
    _SCRIPT,
]
_UV_SHIM = """#!/usr/bin/env bash
[ "$1" = run ] && shift
[ "${1:-}" = --no-build ] && shift
exec "$@"
"""
_FAKE_CROSSHAIR = """#!/usr/bin/env bash
[ "$1" = check ] || exit 3
case " $* " in *" --list_targets "*) cat "$FAKE_LISTING"; exit 0 ;; esac
target="${*: -1}"
if [ "$target" = "${FAKE_CRASH:-}" ]; then
  printf 'Traceback (most recent call last):\\nSyntaxError: x\\n' >&2
  exit 1
fi
case "$target" in
  *crosshair_seed.py)
    [ "${FAKE_SEED_MISSED:-0}" = 1 ] && exit 0
    printf '%s:7: error: false when calling semeada(10)\\n' "$target"
    exit 1 ;;
esac
if [ "$target" = "${FAKE_COUNTEREXAMPLE:-}" ]; then
  printf '%s\\n' "${FAKE_COUNTEREXAMPLE_LINE:-/x/validators.py:9: error: false when calling f(1)}"
  exit 1
fi
if [ "$target" = "${FAKE_PRE_UNSAT:-}" ]; then
  case " $* " in *" --report_all "*) ;; *) exit 0 ;; esac
  printf '/x/validators.py:6: info: Unable to meet precondition.\\n'
  exit 0
fi
case " $* " in *" --report_all "*) printf '/x/m.py:3: info: Confirmed over all paths.\\n' ;; esac
exit 0
"""
_FAKE_PYTEST = """#!/usr/bin/env bash
echo "HYPOTHESIS_PROFILE=$HYPOTHESIS_PROFILE $*" >>"$FAKE_PYTEST_TRACE"
exit "${FAKE_PYTEST_RC:-0}"
"""
_COMPETENCIA = "cnes_domain.kernel.validators.require_competencia"
_KEY = "packages/cnes_domain/src/cnes_domain/kernel/validators.py::crosshair::require_competencia"
_SEXTO = "cnes_domain.kernel.competencia.sexto_dia_util"
_SEXTO_KEY = "packages/cnes_domain/src/cnes_domain/kernel/competencia.py::crosshair::sexto_dia_util"
# Real CrossHair output for a function wrapped by lru_cache: no file before ":0:".
_LRU_COUNTEREXAMPLE = (
    ':0: error: "def _depois_do_quinto(ano: int, mes: int, result: date) -> bool:" yields false'
    " when calling sexto_dia_util(2072, 1) (which returns datetime.date(2072, 1, 8))"
)


def _write(path: Path, text: str, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)


def _source_of(name: str) -> str:
    module = name.rsplit(".", 1)[0]
    return "packages/cnes_domain/src/" + module.replace(".", "/") + ".py"


def _listing(repo: Path, names: frozenset[str], unchecked: frozenset[str] = frozenset()) -> str:
    targets = [
        {
            "name": name,
            "filename": str(repo / _source_of(name)),
            "line": 1,
            "checked": name not in unchecked,
            "reason": "no postconditions" if name in unchecked else "",
        }
        for name in sorted(names)
    ]
    return json.dumps({"targets": targets})


def _repo(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    repo = tmp_path / "repo"
    for name in _TOOLING:
        _write(repo / name, (_ROOT / name).read_text(encoding="utf-8"), 0o755)
    shim = tmp_path / "bin"
    for name, source in (
        ("uv", _UV_SHIM),
        ("crosshair", _FAKE_CROSSHAIR),
        ("pytest", _FAKE_PYTEST),
    ):
        _write(shim / name, source, 0o755)
    listing = tmp_path / "listing.json"
    _write(listing, _listing(repo, TARGETS | RUNTIME_ONLY))
    env = {
        "PATH": os.pathsep.join([str(shim), str(_VENV_BIN), "/usr/bin", "/bin"]),
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
        "CROSSHAIR_BUDGET": "1",
        "FAKE_LISTING": str(listing),
        "FAKE_PYTEST_TRACE": str(tmp_path / "pytest-trace.txt"),
    }
    subprocess.run(["git", "init", "-q"], cwd=repo, env=env, check=True)  # noqa: S607
    return repo, env


def _baseline(repo: Path, entries: dict[str, int]) -> None:
    payload = {"tool": "crosshair", "kind": "violations", "entries": entries}
    _write(repo / "quality/baselines/crosshair.json", json.dumps(payload) + "\n")


def _run(repo: Path, env: dict[str, str], **extra: str) -> tuple[int, str]:
    result = subprocess.run(  # noqa: S603 - gate versionado sob teste
        ["bash", _SCRIPT],  # noqa: S607 - bash do PATH
        cwd=repo,
        env={**env, **extra},
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode, result.stdout + result.stderr


def test_crosshair_passa_na_baseline_e_falha_com_regressao_ou_baseline_encolhivel(
    tmp_path: Path,
) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(repo, env)
    assert rc == 0, output
    assert "crosshair_seed_found" in output
    assert "ratchet_ok tool=crosshair entries=0" in output

    rc, output = _run(repo, env, FAKE_COUNTEREXAMPLE=_COMPETENCIA)
    assert rc == 1, output
    assert f"ratchet_regression tool=crosshair key={_KEY} baseline=0 current=1" in output

    _baseline(repo, {_KEY: 1})
    rc, output = _run(repo, env)
    assert rc == 1, output
    assert f"ratchet_stale tool=crosshair key={_KEY} baseline=1 current=0" in output


def test_contraexemplo_sem_arquivo_de_funcao_com_cache_vira_regressao(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(
        repo, env, FAKE_COUNTEREXAMPLE=_SEXTO, FAKE_COUNTEREXAMPLE_LINE=_LRU_COUNTEREXAMPLE
    )

    assert rc == 1, output
    assert f"ratchet_regression tool=crosshair key={_SEXTO_KEY} baseline=0 current=1" in output
    assert "crosshair_crashed" not in output


def test_crosshair_falha_se_nao_satisfaz_a_precondicao_do_alvo(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(repo, env, FAKE_PRE_UNSAT=_COMPETENCIA)

    assert rc == 2, output
    assert f"crosshair_precondition_unmet target={_COMPETENCIA}" in output
    assert "ratchet_" not in output


def test_crosshair_sem_achar_o_contrato_semeado_nao_gera_chave(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(repo, env, FAKE_SEED_MISSED="1")

    assert rc == 2, output
    assert "crosshair_seed_not_found" in output
    assert "ratchet_" not in output


def test_crosshair_falha_se_alvo_listado_perde_o_contrato(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})
    listing = _listing(repo, TARGETS | RUNTIME_ONLY, frozenset({_COMPETENCIA}))
    _write(tmp_path / "listing.json", listing)

    rc, output = _run(repo, env)

    assert rc == 2, output
    assert f"crosshair_target_unchecked targets={_COMPETENCIA}" in output
    assert "ratchet_" not in output


@pytest.mark.parametrize("target", sorted(RUNTIME_ONLY))
def test_crosshair_nao_roda_contrato_so_de_runtime(tmp_path: Path, target: str) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(repo, env, FAKE_COUNTEREXAMPLE=target)

    assert rc == 0, output
    assert f"target={target} " not in output
    assert "ratchet_ok tool=crosshair entries=0" in output


def test_crosshair_falha_se_a_ferramenta_quebra_num_alvo(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(repo, env, FAKE_CRASH=_COMPETENCIA)

    assert rc == 2, output
    assert f"crosshair_crashed target={_COMPETENCIA}" in output
    assert "ratchet_" not in output


def test_crosshair_roda_as_property_tests_no_backend_crosshair(tmp_path: Path) -> None:
    repo, env = _repo(tmp_path)
    _baseline(repo, {})

    rc, output = _run(repo, env, FAKE_PYTEST_RC="1")

    assert rc == 1, output
    assert "ratchet_ok tool=crosshair entries=0" in output
    trace = (tmp_path / "pytest-trace.txt").read_text(encoding="utf-8")
    assert trace.startswith("HYPOTHESIS_PROFILE=crosshair ")
    assert "tests/negative/test_cpf_strategies.py" in trace


def test_property_tests_do_gate_existem() -> None:
    script = (_ROOT / _SCRIPT).read_text(encoding="utf-8")
    listed = [word for word in script.split() if word.startswith(("tests/", "packages/"))]

    assert listed
    assert [path for path in listed if not (_ROOT / path).is_file()] == []


def test_contraexemplo_vira_uma_ocorrencia_da_chave_do_alvo() -> None:
    target = Target("cnes_domain.kernel.validators", "require_competencia", _KEY.split("::", 1)[0])
    output = (
        "/x/validators.py:9: error: false when calling f('a')\n"
        "/x/validators.py:12: error: ValueError: x when calling f('b')\n"
        "aviso qualquer\n"
    )

    assert counterexamples(output) == 2
    assert target.key == _KEY


def test_contraexemplo_sem_arquivo_conta_e_linha_de_info_nao() -> None:
    output = f"{_LRU_COUNTEREXAMPLE}\n/x/m.py:3: info: Not confirmed.\n"

    assert counterexamples(output) == 1


def test_listagem_mantem_so_alvos_analisados_e_caminho_relativo(tmp_path: Path) -> None:
    listing = _listing(tmp_path, TARGETS, frozenset({_COMPETENCIA}))

    found = checked_targets(listing, tmp_path)

    assert set(found) == TARGETS - {_COMPETENCIA}
    edge = "cnes_domain.control_plane.transitions._legal_job_edge"
    assert found[edge] == Target(
        "cnes_domain.control_plane.transitions",
        "_legal_job_edge",
        "packages/cnes_domain/src/cnes_domain/control_plane/transitions.py",
    )


def test_listagem_recusa_alvo_fora_do_repo(tmp_path: Path) -> None:
    listing = _listing(tmp_path / "outro", frozenset({_COMPETENCIA}))

    with pytest.raises(CrosshairError, match="crosshair_target_outside_root"):
        checked_targets(listing, tmp_path / "repo")


@pytest.mark.parametrize(
    ("found", "message"),
    [
        (TARGETS - {_COMPETENCIA}, f"crosshair_target_unchecked targets={_COMPETENCIA}"),
        (TARGETS | {"cnes_domain.kernel.validators.extra"}, "crosshair_target_unlisted"),
        ((TARGETS | RUNTIME_ONLY) - {_COMPETENCIA}, "crosshair_target_unchecked"),
    ],
)
def test_alvos_analisados_precisam_casar_com_a_lista(found: frozenset[str], message: str) -> None:
    targets = {name: Target("m", name, "p.py") for name in found}

    with pytest.raises(CrosshairError, match=message):
        require_expected(targets)


def test_contrato_so_de_runtime_analisavel_nao_conta_como_fora_da_lista() -> None:
    targets = {name: Target("m", name, "p.py") for name in TARGETS | RUNTIME_ONLY}

    require_expected(targets)


def test_alvo_do_nightly_nao_pode_ser_so_de_runtime() -> None:
    assert not TARGETS & RUNTIME_ONLY
    assert {
        "cnes_domain.kernel.competencia.janela_valida",
        "cnes_domain.kernel.validators.validate_cpf",
        "cnes_domain.kernel.validators.validate_cns",
        "cnes_domain.control_plane.dispatch_identity.require_dispatch_id",
        "cnes_domain.control_plane.ids.run_dependency_key",
    } == RUNTIME_ONLY


@pytest.mark.parametrize("budget", ["0", "601", "2.5", "abc", "-1"])
def test_orcamento_fora_de_inteiro_de_1_a_600_e_recusado(budget: str) -> None:
    assert main(["--budget", budget]) == 2
