"""Formato do OIDC de produção do dashboard, derivado do módulo cognito e da raiz env/prod."""

from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

ROOT = Path(__file__).resolve().parents[2]
COGNITO_MODULE = ROOT / "infra/opentofu/modules/cognito/main.tf"
PROD_ROOT = ROOT / "infra/opentofu/env/prod/main.tf"
REGION = "us-east-2"


def _hcl(path: Path, pattern: str) -> str:
    match = re.search(pattern, path.read_text(encoding="utf-8"))
    if match is None:
        raise AssertionError(f"cognito_contract_missing path={path.name} pattern={pattern}")
    return match[1]


def cognito_contract() -> dict[str, re.Pattern[str]]:
    origin = _hcl(COGNITO_MODULE, r'\bapp_origin\s*=\s*"([^"]+)"')
    callback = _hcl(COGNITO_MODULE, r'\bcallback_urls\s*=\s*\["\$\{local\.app_origin\}(/[^"]*)"\]')
    prefix = _hcl(COGNITO_MODULE, r'\bdomain\s*=\s*"([a-z0-9-]+)\$\{var\.domain_suffix\}"')
    suffix = _hcl(PROD_ROOT, r'\bdomain_suffix\s*=\s*"([a-z0-9]+)"')
    domain = f"https://{prefix}{suffix}.auth.{REGION}.amazoncognito.com"
    issuer = rf"https://cognito-idp\.{REGION}\.amazonaws\.com/{REGION}_[0-9A-Za-z]+"
    return {
        "VITE_OIDC_AUTHORITY": re.compile(issuer),
        "VITE_OIDC_CLIENT_ID": re.compile(r"[0-9a-z]+"),
        "VITE_OIDC_DOMAIN": re.compile(re.escape(domain)),
        "VITE_OIDC_REDIRECT_URI": re.compile(re.escape(origin + callback)),
    }


def cognito_divergences(compiled: Mapping[str, set[str]]) -> list[str]:
    return sorted(
        name
        for name, shape in cognito_contract().items()
        if len(values := compiled.get(name, set())) != 1 or not shape.fullmatch(min(values))
    )
