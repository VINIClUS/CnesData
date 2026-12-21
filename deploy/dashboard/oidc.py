"""Guarda da promoção: OIDC inlinado no dist igual aos outputs do Cognito de produção."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from deploy.dashboard.candidate import read_candidate

if TYPE_CHECKING:
    from collections.abc import Mapping

OUTPUTS = {
    "VITE_OIDC_AUTHORITY": "issuer",
    "VITE_OIDC_CLIENT_ID": "client-id",
    "VITE_OIDC_DOMAIN": "domain",
}
# Vite inlines import.meta.env as an object literal; a minified build drops the key quotes.
_ENTRY = re.compile(r'"?\b(VITE_OIDC_[A-Z_]+)"?\s*:\s*"([^"\\]*)"')


class OidcMismatchError(ValueError):
    pass


def compiled_oidc(contents: Mapping[str, bytes]) -> dict[str, set[str]]:
    """Returns:
    Valores VITE_OIDC_* inlinados nos .js do dist, por nome.
    """
    found: dict[str, set[str]] = {}
    for key, body in contents.items():
        if not key.endswith(".js"):
            continue
        for name, value in _ENTRY.findall(body.decode("utf-8", "replace")):
            found.setdefault(name, set()).add(value)
    return found


def check_oidc(contents: Mapping[str, bytes], expected: Mapping[str, str]) -> None:
    """Raises:
    OidcMismatchError: nome sem output, ausente do dist ou com valor compilado divergente.
    """
    compiled = compiled_oidc(contents)
    divergent = [
        name
        for name, value in sorted(expected.items())
        if not value or compiled.get(name) != {value}
    ]
    if divergent:
        raise OidcMismatchError(f"dashboard_oidc=mismatch names={','.join(divergent)}")


def main(argv: list[str] | None = None) -> int:
    """Raises:
    OidcMismatchError, CandidateError: dist fora do contrato ou do Cognito de produção.
    """
    parser = argparse.ArgumentParser(description="Confere o OIDC compilado no dist do dashboard")
    for name in ("dist-tar", *OUTPUTS.values()):
        parser.add_argument(f"--{name}", required=True)
    arguments = vars(parser.parse_args(argv))
    expected = {name: arguments[option.replace("-", "_")] for name, option in OUTPUTS.items()}
    candidate = read_candidate(Path(arguments["dist_tar"]).read_bytes())
    check_oidc(candidate.contents, expected)
    sys.stdout.write(f"dashboard_oidc=ok names={','.join(sorted(expected))}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
