"""Adapter do mutmut: score por módulo, stage com src/<pkg> e mutante semeado à mão."""

from __future__ import annotations

import io
import json
import subprocess
from typing import TYPE_CHECKING

import pytest

from scripts.quality.adapters.mutmut import (
    SHARDS,
    MutmutError,
    apply_seed,
    build_stage,
    main,
    passthrough,
    score_lines,
    seed_killed,
)

if TYPE_CHECKING:
    from pathlib import Path

_DOMAIN = "packages/cnes_domain/src/cnes_domain"
_PIPELINE = "apps/data_processor/src/data_processor"
_GIT_ENV = {
    "PATH": "/usr/bin:/bin",
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
    "HOME": "/nonexistent",
}
_PYPROJECT = """\
[tool.mutmut]
source_paths = ["src/cnes_domain", "src/data_processor"]
also_copy = ["pytest.ini", "packages", "docs/fixtures/data-plane"]
"""


def _touch(root: Path, relative: str, text: str = "") -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    _touch(repo, f"{_DOMAIN}/kernel/competencia.py", "def f():\n    return 1\n")
    _touch(repo, f"{_DOMAIN}/billing/__init__.py", "def g():\n    return 2\n")
    _touch(repo, f"{_DOMAIN}/control_plane/entities.py")
    _touch(repo, f"{_PIPELINE}/pipeline/delta_reconstruction.py")
    return repo


def _results(*rows: tuple[str, str]) -> str:
    return "".join(f"    {name}: {status}\n" for name, status in rows)


def test_score_do_modulo_conta_killed_e_timeout_sobre_total_sem_skipped(tmp_path: Path) -> None:
    results = _results(
        ("cnes_domain.kernel.competencia.x_f__mutmut_1", "killed"),
        ("cnes_domain.kernel.competencia.x_f__mutmut_2", "timeout"),
        ("cnes_domain.kernel.competencia.x_f__mutmut_3", "survived"),
        ("cnes_domain.kernel.competencia.x_f__mutmut_4", "no tests"),
        ("cnes_domain.kernel.competencia.x_f__mutmut_5", "skipped"),
    )

    lines = score_lines(results, SHARDS["cnes_domain"], _repo(tmp_path))

    assert lines == [f"{_DOMAIN}/kernel/competencia.py::mutmut::cnes_domain.kernel.competencia 50"]


def test_chave_usa_init_do_pacote_e_modulo_de_metodo_de_classe(tmp_path: Path) -> None:
    results = _results(
        ("cnes_domain.billing.x_g__mutmut_1", "killed"),
        ("cnes_domain.control_plane.entities.xǁRunǁvalidar__mutmut_1", "survived"),
        ("cnes_domain.control_plane.entities.xǁRunǁvalidar__mutmut_2", "killed"),
        ("cnes_domain.control_plane.entities.xǁRunǁvalidar__mutmut_3", "suspicious"),
    )

    lines = score_lines(results, SHARDS["cnes_domain"], _repo(tmp_path))

    assert lines == [
        f"{_DOMAIN}/billing/__init__.py::mutmut::cnes_domain.billing 100",
        f"{_DOMAIN}/control_plane/entities.py::mutmut::cnes_domain.control_plane.entities 33.33",
    ]


def test_ignora_mutantes_de_outro_shard_mesmo_nao_checados(tmp_path: Path) -> None:
    results = _results(
        ("cnes_domain.kernel.competencia.x_f__mutmut_1", "killed"),
        ("data_processor.pipeline.delta_reconstruction.x_h__mutmut_1", "not checked"),
    )

    lines = score_lines(results, SHARDS["cnes_domain"], _repo(tmp_path))

    assert lines == [f"{_DOMAIN}/kernel/competencia.py::mutmut::cnes_domain.kernel.competencia 100"]


@pytest.mark.parametrize("status", ["not checked", "check was interrupted by user", "segfault"])
def test_recusa_execucao_incompleta_no_shard(tmp_path: Path, status: str) -> None:
    results = _results(("data_processor.pipeline.delta_reconstruction.x_h__mutmut_1", status))

    with pytest.raises(MutmutError, match="mutmut_incomplete"):
        score_lines(results, SHARDS["data_processor"], _repo(tmp_path))


def test_recusa_status_desconhecido(tmp_path: Path) -> None:
    results = _results(("cnes_domain.kernel.competencia.x_f__mutmut_1", "vivo"))

    with pytest.raises(MutmutError, match="mutmut_status_unknown"):
        score_lines(results, SHARDS["cnes_domain"], _repo(tmp_path))


def test_recusa_shard_sem_nenhum_mutante(tmp_path: Path) -> None:
    with pytest.raises(MutmutError, match="mutmut_no_mutants"):
        score_lines("", SHARDS["cnes_domain"], _repo(tmp_path))


def test_repassa_da_baseline_so_as_chaves_dos_shards_que_nao_rodaram() -> None:
    baseline = {
        "tool": "mutmut",
        "kind": "scores",
        "entries": {
            f"{_DOMAIN}/kernel/competencia.py::mutmut::cnes_domain.kernel.competencia": 80.5,
            f"{_PIPELINE}/pipeline/x.py::mutmut::data_processor.pipeline.x": 70,
        },
    }

    lines = passthrough(json.dumps(baseline), [SHARDS["cnes_domain"]])

    assert lines == [f"{_PIPELINE}/pipeline/x.py::mutmut::data_processor.pipeline.x 70"]


def _git_repo(tmp_path: Path) -> Path:
    repo = _repo(tmp_path)
    _touch(repo, "pyproject.toml", _PYPROJECT)
    _touch(repo, "pytest.ini", "[pytest]\n")
    _touch(repo, "packages/cnes_domain/tests/test_competencia.py")
    _touch(repo, "docs/fixtures/data-plane/a.json", "{}")
    _touch(repo, "docs/fixtures/firebird/grande.zip", "zip")
    _touch(repo, ".gitignore", "*.pyc\n")
    _touch(repo, f"{_DOMAIN}/cache.pyc", "lixo")
    subprocess.run(  # noqa: S603 - git local em repo temporário
        ["git", "init", "-q", str(repo)],  # noqa: S607 - git do PATH
        check=True,
        env=_GIT_ENV,
    )
    return repo


def test_stage_copia_pacotes_para_src_e_os_arquivos_do_also_copy(tmp_path: Path) -> None:
    repo = _git_repo(tmp_path)
    stage = tmp_path / "stage"

    build_stage(repo, stage)

    assert (
        stage / "src/cnes_domain/kernel/competencia.py"
    ).read_text() == "def f():\n    return 1\n"
    assert (stage / "src/data_processor/pipeline/delta_reconstruction.py").is_file()
    assert (stage / "packages/cnes_domain/tests/test_competencia.py").is_file()
    assert (stage / "docs/fixtures/data-plane/a.json").is_file()
    assert (stage / "pyproject.toml").read_text() == _PYPROJECT
    assert not (stage / "docs/fixtures/firebird").exists()
    assert not (stage / "src/cnes_domain/cache.pyc").exists()


def test_stage_recusa_source_path_sem_shard(tmp_path: Path) -> None:
    repo = _git_repo(tmp_path)
    _touch(repo, "pyproject.toml", _PYPROJECT.replace('"src/data_processor"', '"src/outro"'))

    with pytest.raises(MutmutError, match="mutmut_source_without_shard"):
        build_stage(repo, tmp_path / "stage")


@pytest.mark.parametrize("name", sorted(SHARDS))
def test_mutante_semeado_altera_uma_unica_linha_do_canario(tmp_path: Path, name: str) -> None:
    seed = SHARDS[name].seed
    source = f"antes\n{seed.anchor}\ndepois\n"
    target = _touch(tmp_path, f"src/{SHARDS[name].package}/{seed.file}", source)

    apply_seed(tmp_path, SHARDS[name])

    assert seed.mutated != seed.anchor
    assert target.read_text(encoding="utf-8") == f"antes\n{seed.mutated}\ndepois\n"


def test_mutante_semeado_recusa_ancora_ausente(tmp_path: Path) -> None:
    shard = SHARDS["cnes_domain"]
    _touch(tmp_path, f"src/cnes_domain/{shard.seed.file}", "def f():\n    return 1\n")

    with pytest.raises(MutmutError, match="mutmut_seed_anchor"):
        apply_seed(tmp_path, shard)


def test_ancora_do_canario_existe_uma_vez_no_codigo_real() -> None:
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    for shard in SHARDS.values():
        source = (root / shard.repo_root / shard.seed.file).read_text(encoding="utf-8")
        assert source.splitlines().count(shard.seed.anchor) == 1


def _stats_failure(test: str) -> str:
    return (
        "Running stats\n"
        f"FAILED {test}::TestX::test_y - AssertionError\n"
        "1 failed, 40 passed in 2.0s\n"
        "failed to collect stats. runner returned 1\n"
    )


def test_semeado_morto_quando_teste_do_canario_falha_na_coleta_de_stats() -> None:
    shard = SHARDS["cnes_domain"]

    assert seed_killed(_stats_failure(shard.seed.tests), shard)


def test_semeado_sobrevive_quando_a_falha_e_de_outro_teste() -> None:
    shard = SHARDS["cnes_domain"]

    assert not seed_killed(_stats_failure("packages/cnes_domain/tests/test_outro.py"), shard)


def test_semeado_sobrevive_quando_o_mutmut_segue_ate_o_score() -> None:
    shard = SHARDS["data_processor"]
    output = f"PASSED {shard.seed.tests}::test_x\nRunning mutation testing\n2.00 mutations/second\n"

    assert not seed_killed(output, shard)


def test_cli_scores_le_resultados_da_entrada_padrao(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(
        "sys.stdin",
        io.StringIO(_results(("cnes_domain.kernel.competencia.x_f__mutmut_1", "killed"))),
    )

    assert main(["scores", "--shard", "cnes_domain"]) == 0
    assert (
        capsys.readouterr().out
        == f"{_DOMAIN}/kernel/competencia.py::mutmut::cnes_domain.kernel.competencia 100\n"
    )


def test_cli_seed_check_sai_2_quando_semeado_sobrevive(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO("Running mutation testing\n"))

    assert main(["seed-check", "--shard", "cnes_domain"]) == 2
    assert "mutmut_seed_survived shard=cnes_domain" in caplog.text
