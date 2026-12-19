"""Base do ratchet em PR: primeiro pai do merge ref, sem tornar o clone shallow."""

from __future__ import annotations

import subprocess
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_LIB = _ROOT / "scripts/quality/lib.sh"
_ENV = {
    "PATH": "/usr/bin:/bin",
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
    "HOME": "/nonexistent",
}


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - git local em repo temporário
        ["git", "-C", str(repo), *args],  # noqa: S607 - git do PATH
        capture_output=True,
        text=True,
        check=True,
        env=_ENV,
    )
    return result.stdout.strip()


def _commit(repo: Path, baseline: str, accepted: str, message: str) -> None:
    (repo / "quality/baselines").mkdir(parents=True, exist_ok=True)
    (repo / "quality/baselines/demo.json").write_text(baseline, encoding="utf-8")
    (repo / "quality/accepted-regressions.txt").write_text(accepted, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", message)


def _repo_com_merge_ref(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "develop")
    _commit(repo, "base-no-evento\n", "aceite-base\n", "base")
    _git(repo, "checkout", "-q", "-b", "pr")
    _commit(repo, "do-pr\n", "aceite-pr\n", "pr")
    _git(repo, "checkout", "-q", "develop")
    _commit(repo, "develop-andou\n", "aceite-novo\n", "develop andou depois do evento")
    _git(repo, "checkout", "-q", "HEAD~1")
    _git(repo, "merge", "-q", "--no-ff", "-m", "merge ref", "pr")
    return repo


def _base_files(repo: Path, extra_env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    script = (
        f'source "{_LIB}"; _ratchet_base_files demo base.json base-accepted.txt; '
        'printf "rc=%s\\n" "$?"; cat base.json base-accepted.txt'
    )
    return subprocess.run(  # noqa: S603 - bash local com a lib sob teste
        ["bash", "-c", script],  # noqa: S607 - bash do PATH
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
        env={**_ENV, **extra_env},
    )


def test_base_e_o_primeiro_pai_do_merge_ref_mesmo_com_develop_adiante(tmp_path: Path) -> None:
    repo = _repo_com_merge_ref(tmp_path)

    result = _base_files(repo, {"GITHUB_BASE_REF": "develop"})

    assert result.stdout.splitlines() == ["rc=0", "base-no-evento", "aceite-base"]
    assert _git(repo, "rev-parse", "--is-shallow-repository") == "false"


def test_fora_de_pr_nao_ha_base(tmp_path: Path) -> None:
    repo = _repo_com_merge_ref(tmp_path)

    result = _base_files(repo, {})

    assert result.stdout.splitlines() == ["rc=0"]


def test_head_sem_merge_ref_em_pr_falha_fechado(tmp_path: Path) -> None:
    repo = _repo_com_merge_ref(tmp_path)
    _git(repo, "checkout", "-q", "pr")

    result = _base_files(repo, {"GITHUB_BASE_REF": "develop"})

    assert result.stdout.splitlines()[0] == "rc=2"
    assert "ratchet_base_not_merge_ref" in result.stderr
