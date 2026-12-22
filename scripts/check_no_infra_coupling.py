"""Scanner de acoplamento do CnesData com a infra externa do CD (R2 do desacoplamento)."""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

PATTERN = re.compile(
    r"infra-ansible|cnesdata-delivery|cnesdata_delivery|personal.platform|host_gate"
    r"|INFRA_ANSIBLE_REPO|CNESDATA_IA_CHECKOUT|ia_tree",
    re.IGNORECASE,
)
ALLOWLIST: tuple[str, ...] = (
    "docs/superpowers/**",
    "docs/project-context.md",
    "scripts/check_no_infra_coupling.py",
    "scripts/tests/test_check_no_infra_coupling.py",
)


@dataclass(frozen=True, slots=True)
class Finding:
    path: str
    line: int
    match: str


def is_allowed(path: str) -> bool:
    """Args: path: caminho relativo POSIX.
    Returns: True se o path é histórico ou o próprio scanner.
    """
    pure = PurePosixPath(path)
    return any(pure.full_match(glob) for glob in ALLOWLIST)


def scan_file(root: Path, path: str) -> list[Finding]:
    """Args: root: raiz do repositório; path: caminho relativo POSIX.
    Returns: Uma ocorrência por casamento, em ordem de linha; vazio para binário ou allowlist.
    """
    target = root / path
    if is_allowed(path) or not target.is_file():
        return []
    try:
        text = target.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return []
    return [
        Finding(path, number, match.group())
        for number, line in enumerate(text.split("\n"), start=1)
        for match in PATTERN.finditer(line)
    ]


def scan(root: Path, paths: list[str]) -> list[Finding]:
    """Args: root: raiz do repositório; paths: caminhos relativos POSIX.
    Returns: Ocorrências de todos os paths, ordenadas por path e linha.
    """
    return [finding for path in sorted(set(paths)) for finding in scan_file(root, path)]


def discover(root: Path) -> list[str]:
    """Args: root: raiz de um repositório git.
    Returns: Arquivos rastreados e não ignorados, incluindo novos ainda sem commit.
    Raises: FileNotFoundError: git ausente no PATH ou root inexistente.
    """
    git = shutil.which("git")
    if git is None:
        raise FileNotFoundError("executable=git")
    result = subprocess.run(
        [git, "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=root.resolve(strict=True),
        check=True,
        capture_output=True,
        text=True,
    )
    return [path for path in result.stdout.split("\0") if path]


def _report(findings: list[Finding]) -> None:
    for finding in findings:
        sys.stdout.write(
            f"infra_coupling location={finding.path}:{finding.line} match={finding.match}\n",
        )
    files = len({finding.path for finding in findings})
    sys.stdout.write(f"infra_coupling_findings={len(findings)} files={files}\n")


def main(argv: list[str] | None = None) -> int:
    """Args: argv: argumentos de linha de comando (`--root`).
    Returns: 0 sem ocorrências; 1 com ocorrências.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args(argv)
    root: Path = args.root
    findings = scan(root, discover(root))
    _report(findings)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
