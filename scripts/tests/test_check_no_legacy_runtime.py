"""Testes do scanner de ausência do runtime legado (MIG-014)."""

from __future__ import annotations

import shutil
import subprocess
from typing import TYPE_CHECKING

import pytest

from scripts.check_no_legacy_runtime import Finding, _python_hits, main, scan

if TYPE_CHECKING:
    from pathlib import Path


def _write(root: Path, rel: str, text: str) -> str:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")
    return rel


def _tokens(root: Path, rel: str, text: str) -> list[str]:
    _write(root, rel, text)
    return [finding.token for finding in scan(root, [rel])]


def test_rejeita_import_sqlalchemy_em_codigo_runtime(tmp_path: Path) -> None:
    rel = "apps/central_api/src/central_api/x.py"
    _write(tmp_path, rel, "import os\nfrom sqlalchemy import text\n")

    assert scan(tmp_path, [rel]) == [Finding(rel, 2, "sqlalchemy")]


def test_rejeita_from_google_cloud_import_bigquery(tmp_path: Path) -> None:
    rel = "packages/cnes_infra/src/cnes_infra/x.py"

    assert _tokens(tmp_path, rel, "from google.cloud import bigquery\n") == [
        "google-cloud-bigquery",
    ]


def test_normaliza_pandas_gbq_e_bigquery_storage_no_manifest(tmp_path: Path) -> None:
    text = 'deps = [\n  "pandas_gbq>=0.2",\n  "google-cloud-bigquery-storage",\n]\n'

    assert _tokens(tmp_path, "packages/cnes_infra/pyproject.toml", text) == [
        "pandas-gbq",
        "google-cloud-bigquery",
    ]


def test_rejeita_psycopg2_e_asyncpg_por_prefixo(tmp_path: Path) -> None:
    text = "psycopg2-binary==2.9\nasyncpg==0.30\n"

    assert _tokens(tmp_path, "apps/x/requirements.txt", text) == ["psycopg", "asyncpg"]


def test_rejeita_variavel_prefixada_vite_keycloak(tmp_path: Path) -> None:
    rel = "apps/web_dashboard/src/auth.ts"

    assert _tokens(tmp_path, rel, "const u = import.meta.env.VITE_KEYCLOAK_URL;\n") == [
        "KEYCLOAK_",
    ]


def test_nao_confunde_dynamodb_url_com_db_url(tmp_path: Path) -> None:
    text = "DYNAMODB_URL=http://x\nPG_DB_URL=postgres://x\n"

    assert _tokens(tmp_path, ".env.example", text) == ["DB_URL"]


def test_minio_e_case_insensitive_em_docs_operacionais(tmp_path: Path) -> None:
    assert _tokens(tmp_path, "docs/architecture.md", "Sobe o MinIO local.\n") == ["minio"]


def test_rejeita_tokens_do_storage_legado(tmp_path: Path) -> None:
    text = "S3PresignedStorage\ncnes_infra.storage.s3_presigned\nbucket cnesdata-landing\n"

    assert _tokens(tmp_path, "docs/development.md", text) == [
        "S3PresignedStorage",
        "s3_presigned",
        "cnesdata-landing",
    ]


def test_rejeita_import_go_e_ts(tmp_path: Path) -> None:
    go = 'import "github.com/minio/minio-go/v7"\n'
    ts = 'import { Pool } from "asyncpg";\n'

    assert _tokens(tmp_path, "apps/dump_agent_go/internal/x.go", go) == ["minio"]
    assert _tokens(tmp_path, "apps/web_dashboard/src/x.ts", ts) == ["asyncpg"]


def test_comentario_de_supressao_nao_silencia(tmp_path: Path) -> None:
    text = "import alembic  # noqa: legacy-runtime allow\n"

    assert _tokens(tmp_path, "scripts/x.py", text) == ["alembic"]


@pytest.mark.parametrize(
    "rel",
    [
        "tests/integration/test_x.py",
        "apps/central_api/tests/test_x.py",
        "scripts/tests/test_x.py",
        "scripts/x_test.py",
        "apps/dump_agent_go/internal/x_test.go",
        "apps/web_dashboard/src/x.test.tsx",
        "uv.lock",
        "apps/web_dashboard/bun.lock",
        "apps/dump_agent_go/go.sum",
        "docs/project-context.md",
    ],
)
def test_ignora_arquivo_fora_do_escopo(tmp_path: Path, rel: str) -> None:
    assert _tokens(tmp_path, rel, "sqlalchemy DB_URL\n") == []


@pytest.mark.parametrize(
    "rel",
    [
        "docs/superpowers/specs/x.md",
        "docs/runbooks/legacy-retirement-attestation.md",
        "scripts/check_no_legacy_runtime.py",
    ],
)
def test_excecao_por_path_libera_qualquer_token(tmp_path: Path, rel: str) -> None:
    assert _tokens(tmp_path, rel, "minio DB_URL KEYCLOAK_X\n") == []


def test_excecao_do_workflow_de_producao_libera_so_o_placeholder(tmp_path: Path) -> None:
    text = "DB_URL: postgresql+psycopg://x\nMINIO_ROOT_USER: y\n"

    assert _tokens(tmp_path, ".github/workflows/production-runtime.yml", text) == ["minio"]


def test_raw_aws_permitido_so_no_runtime_raw(tmp_path: Path) -> None:
    text = "RAW_AWS_REGION=sa-east-1\n"

    assert _tokens(tmp_path, "apps/central_api/src/central_api/raw_aws_runtime.py", text) == []
    assert _tokens(tmp_path, "deploy/aws/raw/export_env.py", text) == []
    assert _tokens(tmp_path, "apps/data_processor/src/data_processor/x.py", text) == [
        "RAW_AWS_",
    ]


def test_ignora_path_ausente_no_disco(tmp_path: Path) -> None:
    assert scan(tmp_path, ["apps/central_api/src/central_api/removido.py"]) == []


def test_ignora_python_com_erro_de_sintaxe_no_ast(tmp_path: Path) -> None:
    assert _tokens(tmp_path, "scripts/x.py", "def (:\n  minio\n") == ["minio"]


def _git_repo(root: Path) -> None:
    git = shutil.which("git")
    assert git is not None
    subprocess.run([git, "init", "-q", str(root)], check=True)


def test_main_sai_1_e_lista_path_linha_token(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _git_repo(tmp_path)
    _write(tmp_path, "docker-compose.yml", "services:\n  minio:\n    image: x\n")

    assert main(["--root", str(tmp_path)]) == 1

    out = capsys.readouterr().out
    assert "docker-compose.yml:2: minio" in out
    assert "legacy_runtime_findings=1 files=1" in out


def test_main_sai_0_sem_achados(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _git_repo(tmp_path)
    _write(tmp_path, "docker-compose.yml", "services:\n  api:\n    image: x\n")

    assert main(["--root", str(tmp_path)]) == 0
    assert "legacy_runtime_findings=0" in capsys.readouterr().out


@pytest.mark.parametrize(
    "rel",
    [
        "README.md",
        "CLAUDE.md",
        "apps/central_api/CLAUDE.md",
        "docs/architecture.md",
        "docs/architecture/edge-and-contracts.md",
        "docs/quality.md",
        "docs/quality/governance.md",
        "docs/runbooks/operacao-geral.md",
    ],
)
def test_escopo_sem_docs_ignora_docs_operacionais(tmp_path: Path, rel: str) -> None:
    _write(tmp_path, rel, "Sobe o MinIO com DB_URL.\n")

    assert scan(tmp_path, [rel], scope="no-docs") == []
    assert [f.token for f in scan(tmp_path, [rel], scope="full")] == ["minio", "DB_URL"]


def test_escopo_sem_docs_mantem_codigo_e_config(tmp_path: Path) -> None:
    rel = _write(tmp_path, ".env.example", "DB_URL=x\n")

    assert scan(tmp_path, [rel], scope="no-docs") == [Finding(rel, 1, "DB_URL")]


@pytest.mark.parametrize(
    "rel",
    [
        "deploy/prod/docker-compose.prod.yml",
        "deploy/prod/deploy.sh",
        "docs/runbooks/deploy-main.md",
    ],
)
def test_paths_da_prod_legada_removida_nao_tem_mais_excecao(tmp_path: Path, rel: str) -> None:
    assert _tokens(tmp_path, rel, "MinIO DB_URL\n") == ["minio", "DB_URL"]


def test_runbook_aposentado_nao_libera_mais_o_bucket_de_landing(tmp_path: Path) -> None:
    rel = "docs/runbooks/vps-processor-retirement.md"

    assert _tokens(tmp_path, rel, "bucket cnesdata-landing\n") == ["cnesdata-landing"]


def test_main_no_escopo_sem_docs_ignora_readme(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _git_repo(tmp_path)
    _write(tmp_path, "README.md", "Sobe o MinIO.\n")

    assert main(["--root", str(tmp_path), "--scope", "no-docs"]) == 0
    assert main(["--root", str(tmp_path)]) == 1
    assert "README.md:1: minio" in capsys.readouterr().out


def test_import_de_submodulo_e_variante_e_achado(tmp_path: Path) -> None:
    text = "import psycopg_pool\nimport psycopg2.extras\nfrom alembic.config import Config\n"

    assert _tokens(tmp_path, "scripts/x.py", text) == ["psycopg", "psycopg", "alembic"]


def test_main_recusa_root_inexistente(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        main(["--root", str(tmp_path / "ausente")])


@pytest.mark.parametrize(
    ("rel", "text", "token"),
    [
        ("docker-compose.yml", "    image: postgres:16-alpine\n", "postgres-image"),
        (".github/workflows/x.yml", "        image: postgres:16-alpine\n", "postgres-image"),
        ("docker-compose.yml", "    image: quay.io/keycloak/keycloak:25.0\n", "keycloak"),
        (".env.example", "URL=postgresql://u:p@h/db\n", "postgresql-url"),
        (".github/workflows/x.yml", "  X: postgresql+asyncpg://u:p@h/db\n", "postgresql-url"),
    ],
)
def test_rejeita_servico_legado_em_compose_ci_e_env(
    tmp_path: Path,
    rel: str,
    text: str,
    token: str,
) -> None:
    assert token in _tokens(tmp_path, rel, text)


def test_servico_legado_so_vale_para_config(tmp_path: Path) -> None:
    assert _tokens(tmp_path, "scripts/x.py", "# postgres:16 keycloak\n") == []


def test_placeholder_de_producao_libera_a_url_postgresql(tmp_path: Path) -> None:
    text = "  DB_URL: postgresql+psycopg://x\n"

    assert _tokens(tmp_path, ".github/workflows/production-runtime.yml", text) == []


@pytest.mark.parametrize(
    "rel",
    [
        "apps/dump_agent_go/scripts/ci/raw_smoke.ps1",
        "apps/web_dashboard/scripts/smoke.sh",
    ],
)
def test_scripts_de_app_entram_no_escopo(tmp_path: Path, rel: str) -> None:
    assert _tokens(tmp_path, rel, '$env:DB_URL = "x"\n') == ["DB_URL"]


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import minio_helper\n", []),
        ("import alembic_utils\n", []),
        ("import minio\n", ["minio"]),
        ("from minio.api import Minio\n", ["minio"]),
        ("import psycopg2.extras\n", ["psycopg"]),
        ("import psycopg_pool\n", ["psycopg"]),
        ("from google.cloud import bigquery_storage\n", ["google-cloud-bigquery"]),
    ],
)
def test_import_compara_nome_exato_do_modulo(source: str, expected: list[str]) -> None:
    assert [token for _l, _c, token in _python_hits(source)] == expected
