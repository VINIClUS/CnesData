"""Runner de checks.d: executa todos os checks e agrega falhas."""

from __future__ import annotations

import subprocess
from pathlib import Path

from scripts.quality.adapters.ruff_format import keys

_ROOT = Path(__file__).resolve().parents[2]
_RUNNER = _ROOT / "scripts/quality/run_checks.sh"


def _check(directory: Path, name: str, body: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8")


def _run(directory: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - bash local e runner sob teste
        ["bash", str(_RUNNER), str(directory)],  # noqa: S607 - bash do PATH
        capture_output=True,
        text=True,
        check=False,
        env={"PATH": "/usr/bin:/bin"},
    )


def test_executa_todos_os_checks_e_falha_se_algum_falhar(tmp_path: Path) -> None:
    _check(tmp_path, "10-ok.sh", "echo ran-ok")
    _check(tmp_path, "20-falha.sh", "echo ran-falha; exit 3")
    _check(tmp_path, "30-ok.sh", "echo ran-depois")

    result = _run(tmp_path)

    assert result.returncode == 1
    assert "ran-ok" in result.stdout
    assert "ran-depois" in result.stdout
    assert "quality_check name=20-falha rc=3" in result.stdout
    assert "quality_checks_failed dir=" in result.stdout
    assert "checks=20-falha" in result.stdout


def test_executa_em_ordem_lexica(tmp_path: Path) -> None:
    _check(tmp_path, "20-b.sh", "echo segundo")
    _check(tmp_path, "10-a.sh", "echo primeiro")

    result = _run(tmp_path)

    assert result.returncode == 0
    assert result.stdout.index("primeiro") < result.stdout.index("segundo")


def test_diretorio_vazio_passa(tmp_path: Path) -> None:
    assert _run(tmp_path).returncode == 0


def test_diretorio_ausente_falha_fechado(tmp_path: Path) -> None:
    result = _run(tmp_path / "nao-existe")

    assert result.returncode == 2
    assert "quality_checks_dir_missing" in result.stdout


def test_ignora_arquivos_que_nao_sao_sh(tmp_path: Path) -> None:
    _check(tmp_path, "README.md", "exit 9")

    assert _run(tmp_path).returncode == 0


def test_adapter_ruff_format_gera_chave_por_arquivo_sem_linha() -> None:
    output = (
        "Would reformat: apps/b.py\n"
        "warning: ignorado\n"
        "Would reformat: apps/a.py\n"
        "2 files would be reformatted, 9 files already formatted\n"
    )

    assert keys(output) == [
        "apps/a.py::ruff-format::file",
        "apps/b.py::ruff-format::file",
    ]


def test_checks_d_versionados_sao_executaveis_por_bash() -> None:
    for script in sorted((_ROOT / "scripts/quality").glob("*.d/*.sh")):
        result = subprocess.run(  # noqa: S603 - sintaxe de script versionado
            ["bash", "-n", str(script)],  # noqa: S607 - bash do PATH
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, f"script={script.name} err={result.stderr}"


def test_check_que_estoura_o_tempo_falha_e_os_demais_rodam(tmp_path: Path) -> None:
    _check(tmp_path, "10-trava.sh", "sleep 30")
    _check(tmp_path, "20-ok.sh", "echo ran-depois")

    result = subprocess.run(  # noqa: S603 - bash local e runner sob teste
        ["bash", str(_RUNNER), str(tmp_path)],  # noqa: S607 - bash do PATH
        capture_output=True,
        text=True,
        check=False,
        env={"PATH": "/usr/bin:/bin", "QUALITY_CHECK_TIMEOUT": "1"},
        timeout=20,
    )

    assert result.returncode == 1
    assert "quality_check name=10-trava rc=124" in result.stdout
    assert "ran-depois" in result.stdout
