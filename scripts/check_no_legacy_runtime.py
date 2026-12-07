"""Scanner de ausência do runtime legado (MIG-014, #280): Postgres, MinIO, BigQuery, Keycloak."""
from __future__ import annotations

import argparse
import ast
import re
import shutil
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

_LEFT = r"(?<![A-Za-z0-9])"
_SEP = r"[-_.]"

DENY_PACKAGES: tuple[str, ...] = (
    "sqlalchemy", "psycopg", "asyncpg", "alembic", "minio", "basedosdados",
    "google-cloud-bigquery", "pandas-gbq",
)
DENY_TOKENS: tuple[str, ...] = (
    "DB_URL", "MINIO_", "GCP_PROJECT_ID", "KEYCLOAK_", "S3PresignedStorage", "s3_presigned",
    "cnesdata-landing", "RAW_AWS_",
)

RUNTIME_GLOBS: tuple[str, ...] = (
    "apps/*/src/**/*.py", "packages/*/src/**/*.py", "apps/*/docker/**", "apps/*/scripts/**",
    "scripts/**/*.py", "scripts/**/*.sh", "scripts/**/*.ps1", "deploy/**/*.py",
    "deploy/**/*.sh", "apps/dump_agent_go/**/*.go", "apps/web_dashboard/src/**/*.ts",
    "apps/web_dashboard/src/**/*.tsx",
)
MANIFEST_GLOBS: tuple[str, ...] = (
    "**/pyproject.toml", "**/package.json", "**/go.mod", "**/requirements*.txt",
    "**/Dockerfile*", "**/Makefile", "pytest.ini", ".coveragerc", "sonar-project.properties",
)
CONFIG_GLOBS: tuple[str, ...] = (
    "**/.env.example", "**/*.env.example", "**/.env.*.example", "**/docker-compose*.yml",
    "**/docker-compose*.yaml", "**/compose*.yml", "**/compose*.yaml",
    "docker-compose.keycloak/**", ".github/workflows/*.yml", ".github/actions/**",
    ".pre-commit-config.yaml",
)
DOC_GLOBS: tuple[str, ...] = (
    "README.md", "CLAUDE.md", "AGENTS.md", "apps/*/CLAUDE.md", "apps/*/README.md",
    "packages/*/CLAUDE.md", "packages/*/README.md", "docs/architecture.md",
    "docs/development.md", "docs/roadmap.md", "docs/production-readiness.md",
    "docs/perf-testing.md", "docs/runbooks/**/*.md",
)
CODE_GLOBS = RUNTIME_GLOBS + MANIFEST_GLOBS + CONFIG_GLOBS
SCOPES: dict[str, tuple[str, ...]] = {
    "full": CODE_GLOBS + DOC_GLOBS,
    "no-docs": CODE_GLOBS,
}

TEST_GLOBS: tuple[str, ...] = (
    "**/tests/**", "**/__tests__/**", "**/test_*.py", "**/*_test.py", "**/*_test.go",
    "**/*.test.ts", "**/*.test.tsx", "**/*.spec.ts", "**/*.spec.tsx",
)
LOCKFILE_REASON = "transitive pins; manifests plus a single `uv lock` are the requirement"
LOCKFILES: tuple[str, ...] = ("uv.lock", "bun.lock", "bun.lockb", "go.sum", "package-lock.json")


@dataclass(frozen=True, slots=True)
class PathException:
    glob: str
    tokens: tuple[str, ...] | None
    reason: str


_RAW_RUNTIME = "RAW_AWS_* belongs to the VPS raw runtime (#294)"
_PLACEHOLDER = ("DB_URL", "psycopg", "postgresql-url")
_PROD_LEGACY = "VPS prod stays on the frozen legacy image until the last #280 step (#473)"
EXCEPTIONS: tuple[PathException, ...] = (
    PathException("docs/superpowers/**", None, "approved specs and plans"),
    PathException(
        "docs/runbooks/legacy-retirement-attestation.md", None, "MIG-013 attestation evidence",
    ),
    PathException("deploy/prod/**", None, _PROD_LEGACY),
    PathException(".github/workflows/deploy-main.yml", None, _PROD_LEGACY),
    PathException("docs/runbooks/deploy-main.md", None, _PROD_LEGACY),
    PathException("release/**", None, "delivery release contract, frozen"),
    PathException("tests/production/**", None, "delivery production gate, frozen"),
    PathException(
        ".github/workflows/verify-production.yml", _PLACEHOLDER, "frozen DB_URL placeholder",
    ),
    PathException(
        ".github/workflows/production-runtime.yml", _PLACEHOLDER, "frozen DB_URL placeholder",
    ),
    PathException("scripts/check_no_legacy_runtime.py", None, "the deny list itself"),
    PathException(
        "scripts/tests/test_check_no_legacy_runtime.py", None, "deny list fixtures",
    ),
    PathException("tests/acceptance/test_no_legacy_runtime.py", None, "deny list fixtures"),
    PathException(
        "apps/central_api/src/central_api/raw_aws_runtime.py", ("RAW_AWS_",), _RAW_RUNTIME,
    ),
    PathException("apps/central_api/src/central_api/deps.py", ("RAW_AWS_",), _RAW_RUNTIME),
    PathException("apps/central_api/CLAUDE.md", ("RAW_AWS_",), _RAW_RUNTIME),
    PathException("deploy/aws/raw/**", ("RAW_AWS_",), _RAW_RUNTIME),
    PathException("docs/runbooks/raw-edge-jobs.md", ("RAW_AWS_",), _RAW_RUNTIME),
    PathException("docs/runbooks/aws-runtime-validation.md", ("RAW_AWS_",), _RAW_RUNTIME),
    PathException(".env.example", ("RAW_AWS_",), _RAW_RUNTIME),
    PathException(
        "docs/runbooks/vps-processor-retirement.md",
        ("cnesdata-landing",),
        "prod T0 lists the legacy landing bucket before the #473 retirement",
    ),
)


@dataclass(frozen=True, slots=True)
class Finding:
    path: str
    line: int
    token: str


def _package_pattern(name: str) -> re.Pattern[str]:
    body = _SEP.join(re.escape(part) for part in name.split("-"))
    return re.compile(_LEFT + body, re.IGNORECASE)


_RULES: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    [(name, _package_pattern(name)) for name in DENY_PACKAGES]
    + [(token, re.compile(_LEFT + re.escape(token))) for token in DENY_TOKENS]
)
_CONFIG_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("postgres-image", re.compile(r"(?<![\w.-])postgres:[\w.]")),
    ("postgresql-url", re.compile(r"(?<![A-Za-z0-9])postgresql(?:\+\w+)?://")),
    ("keycloak", re.compile(_LEFT + "keycloak", re.IGNORECASE)),
)
DENY_MODULES: dict[str, tuple[str, ...]] = {
    "sqlalchemy": ("sqlalchemy",),
    "psycopg": ("psycopg", "psycopg2", "psycopg_pool"),
    "asyncpg": ("asyncpg",),
    "alembic": ("alembic",),
    "minio": ("minio",),
    "basedosdados": ("basedosdados",),
    "google-cloud-bigquery": (
        "google.cloud.bigquery", "google.cloud.bigquery_storage",
        "google.cloud.bigquery_connection",
    ),
    "pandas-gbq": ("pandas_gbq",),
}


def _matches(path: str, globs: tuple[str, ...]) -> bool:
    pure = PurePosixPath(path)
    return any(pure.full_match(glob) for glob in globs)


def in_scope(path: str, scope: str = "full") -> bool:
    """Args: path: caminho relativo POSIX; scope: chave de SCOPES.
    Returns: True se o arquivo pertence às categorias varridas no escopo.
    """
    if PurePosixPath(path).name in LOCKFILES or _matches(path, TEST_GLOBS):
        return False
    return _matches(path, SCOPES[scope])


def is_excepted(path: str, token: str) -> bool:
    """Args: path: caminho relativo POSIX; token: entrada da deny list.
    Returns: True se uma exceção explícita por path cobre o token.
    """
    pure = PurePosixPath(path)
    return any(
        pure.full_match(exc.glob) and (exc.tokens is None or token in exc.tokens)
        for exc in EXCEPTIONS
    )


def _text_hits(
    text: str, rules: tuple[tuple[str, re.Pattern[str]], ...] = _RULES,
) -> list[tuple[int, int, str]]:
    hits: list[tuple[int, int, str]] = []
    for number, line in enumerate(text.splitlines(), start=1):
        taken: set[int] = set()
        for token, pattern in rules:
            for match in pattern.finditer(line):
                if match.start() not in taken:
                    taken.add(match.start())
                    hits.append((number, match.start(), token))
    return hits


def _imported_modules(tree: ast.AST) -> list[tuple[int, int, str]]:
    modules: list[tuple[int, int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules += [(node.lineno, node.col_offset, a.name) for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules += [
                (node.lineno, node.col_offset, f"{node.module}.{a.name}") for a in node.names
            ]
    return modules


def _python_hits(text: str) -> list[tuple[int, int, str]]:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return []
    hits: list[tuple[int, int, str]] = []
    for line, col, module in _imported_modules(tree):
        lowered = module.lower()
        hits += [
            (line, col, token) for token, modules in DENY_MODULES.items()
            if any(lowered == m or lowered.startswith(f"{m}.") for m in modules)
        ]
    return hits


def scan_file(root: Path, path: str, scope: str = "full") -> list[Finding]:
    """Args: root: raiz do repositório; path: caminho relativo POSIX; scope: chave de SCOPES.
    Returns: Achados do arquivo, ordenados por linha, sem duplicata por linha e token.
    """
    target = root / path
    if not in_scope(path, scope) or not target.is_file():
        return []
    try:
        text = target.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return []
    rules = _RULES + _CONFIG_RULES if _matches(path, CONFIG_GLOBS) else _RULES
    hits = _text_hits(text, rules)
    if path.endswith(".py"):
        hits += _python_hits(text)
    seen: set[tuple[int, str]] = set()
    findings: list[Finding] = []
    for line, _col, token in sorted(hits):
        if (line, token) not in seen and not is_excepted(path, token):
            seen.add((line, token))
            findings.append(Finding(path, line, token))
    return findings


def scan(root: Path, paths: list[str], scope: str = "full") -> list[Finding]:
    """Args: root: raiz do repositório; paths: caminhos relativos POSIX; scope: chave de SCOPES.
    Returns: Achados de todos os paths, ordenados por path e linha.
    """
    return [
        finding for path in sorted(set(paths)) for finding in scan_file(root, path, scope)
    ]


def discover(root: Path) -> list[str]:
    """Args: root: raiz de um repositório git.
    Returns: Arquivos rastreados e não ignorados, incluindo novos ainda sem commit.
    Raises: FileNotFoundError: git ausente no PATH ou root inexistente.
    """
    git = shutil.which("git")
    if git is None:
        raise FileNotFoundError("executable=git")
    result = subprocess.run(
        [git, "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=root.resolve(strict=True), check=True, capture_output=True, text=True,
    )
    return [line for line in result.stdout.splitlines() if line]


def _report(findings: list[Finding]) -> None:
    for finding in findings:
        sys.stdout.write(f"{finding.path}:{finding.line}: {finding.token}\n")
    per_path = Counter(finding.path for finding in findings)
    for path, count in sorted(per_path.items()):
        sys.stdout.write(f"summary path={path} findings={count}\n")
    sys.stdout.write(f"legacy_runtime_findings={len(findings)} files={len(per_path)}\n")


def main(argv: list[str] | None = None) -> int:
    """Args: argv: argumentos de linha de comando (`--root`, `--scope full|no-docs`).
    Returns: 0 sem achados; 1 com achados.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--scope", choices=sorted(SCOPES), default="full")
    args = parser.parse_args(argv)
    root: Path = args.root
    findings = scan(root, discover(root), args.scope)
    _report(findings)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
