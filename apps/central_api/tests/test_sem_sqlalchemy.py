"""Importar a API e o pacote de auth não carrega SQLAlchemy, psycopg nem Alembic."""

import subprocess
import sys

_PROBE = """
import sys
import cnes_infra.auth
import central_api.app
legacy = sorted(m for m in sys.modules if m.split(".")[0] in {"sqlalchemy", "psycopg", "alembic"})
print(",".join(legacy))
"""


def test_import_da_api_e_do_auth_nao_puxa_postgres() -> None:
    env = {"PATH": "/usr/bin:/bin", "PROFILE": "aws"}
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _PROBE],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )
    assert result.stdout.strip() == ""
