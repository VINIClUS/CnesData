"""promote.sh devolve aos arquivos do infra/opentofu o modo do git antes do tofu."""

from __future__ import annotations

import shutil
import stat
from typing import TYPE_CHECKING

from tests.deploy._ci_fakes import promote_env, run_git, run_script, tool_calls

if TYPE_CHECKING:
    from pathlib import Path

TOFU_MODES = r"""#!/usr/bin/env bash
printf 'tofu %s\n' "$*" >> "$CALLS"
[ -e "$FAKE_DIR/tofu-modes" ] || find . -path ./.git -prune -o -type f -printf '%m %P\n' \
  > "$FAKE_DIR/tofu-modes"
"""


def _tofu_repo(tmp_path: Path, files: dict[str, int]) -> tuple[Path, dict[str, str]]:
    env = promote_env(tmp_path, "present") | {"GIT_CONFIG_NOSYSTEM": "1"}
    (tmp_path / "bin/tofu").write_text(TOFU_MODES)
    work = tmp_path / "work"
    run_git(tmp_path, env, "init", "-q", str(work))
    for name, mode in files.items():
        path = work / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x")
        path.chmod(mode)
    return work, env


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def test_promote_volta_o_modo_do_infra_opentofu_ao_do_git_antes_do_tofu(tmp_path: Path) -> None:
    work, env = _tofu_repo(
        tmp_path,
        {
            "infra/opentofu/modules/athena/cutoff_handler.py": 0o600,
            "infra/opentofu/modules/athena/main.tf": 0o664,
            "infra/opentofu/bin/check.sh": 0o755,
            "deploy/fora.sh": 0o600,
        },
    )
    run_git(work, env, "add", ".")
    assert run_git(work, env, "ls-files", "-s", "infra/opentofu/bin/check.sh").startswith("100755")
    (work / "infra/opentofu/bin/check.sh").chmod(0o700)
    (work / "infra/opentofu/nao-rastreado.tf").write_text("x")
    (work / "infra/opentofu/nao-rastreado.tf").chmod(0o600)
    result = run_script("promote.sh", env, "apply", cwd=work)
    assert result.returncode == 0, result.stderr
    seen = dict(
        line.split(" ", 1)[::-1] for line in (tmp_path / "tofu-modes").read_text().splitlines()
    )
    assert seen == {
        "infra/opentofu/modules/athena/cutoff_handler.py": "644",
        "infra/opentofu/modules/athena/main.tf": "644",
        "infra/opentofu/bin/check.sh": "755",
        "infra/opentofu/nao-rastreado.tf": "600",
        "deploy/fora.sh": "600",
    }


def test_promote_fora_de_um_repo_git_falha_fechado_antes_do_tofu(tmp_path: Path) -> None:
    work, env = _tofu_repo(tmp_path, {"infra/opentofu/main.tf": 0o600})
    shutil.rmtree(work / ".git")
    env["GIT_CEILING_DIRECTORIES"] = str(tmp_path)
    result = run_script("promote.sh", env, "apply", cwd=work)
    assert result.returncode != 0
    assert "tofu_modes=failed" in result.stderr
    assert not tool_calls(tmp_path, "tofu")
    assert _mode(work / "infra/opentofu/main.tf") == 0o600


def test_promote_com_chmod_que_falha_no_meio_da_lista_falha_fechado(tmp_path: Path) -> None:
    work, env = _tofu_repo(
        tmp_path, {f"infra/opentofu/{name}.tf": 0o600 for name in ("a", "b", "c")}
    )
    run_git(work, env, "add", ".")
    (work / "infra/opentofu/b.tf").unlink()
    result = run_script("promote.sh", env, "apply", cwd=work)
    assert result.returncode != 0
    assert "tofu_modes=failed" in result.stderr
    assert not tool_calls(tmp_path, "tofu")


def test_promote_fora_da_raiz_do_repo_sem_arquivo_casado_falha_fechado(tmp_path: Path) -> None:
    work, env = _tofu_repo(
        tmp_path,
        {
            "infra/opentofu/main.tf": 0o600,
            "deploy/fora.sh": 0o600,
        },
    )
    run_git(work, env, "add", ".")
    result = run_script("promote.sh", env, "apply", cwd=work / "deploy")
    assert result.returncode != 0
    assert "tofu_modes=failed" in result.stderr
    assert not tool_calls(tmp_path, "tofu")


def test_promote_recusa_symlink_rastreado_no_infra_opentofu(tmp_path: Path) -> None:
    work, env = _tofu_repo(tmp_path, {"fora.txt": 0o600})
    (work / "infra/opentofu").mkdir(parents=True)
    (work / "infra/opentofu/link").symlink_to("../../fora.txt")
    run_git(work, env, "add", ".")
    result = run_script("promote.sh", env, "apply", cwd=work)
    assert result.returncode != 0
    assert "tofu_mode=unsupported mode=120000 path=infra/opentofu/link" in result.stderr
    assert not tool_calls(tmp_path, "tofu")
    assert _mode(work / "fora.txt") == 0o600
