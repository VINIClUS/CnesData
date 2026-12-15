import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
PRIVATE_TFVARS = "CNESDATA_PRIVATE_TFVARS"
PRIVATE_SIBLINGS = ("deployer.tfvars.json", "prod-pinned.tfvars.json")
PUBLIC_FILES = (
    "infra/opentofu/env/prod/prod.tfvars.example.json",
    "infra/opentofu/env/deployer/deployer.tfvars.example.json",
    "tests/production/infra/_api_runtime_config_live.json",
    "tests/production/infra/_prod_inputs_native.py",
    "tests/production/infra/test_deployer_root.py",
    "tests/production/infra/test_prod_inputs.py",
    "docs/runbooks/opentofu-prod-inputs.md",
)
REGION = re.compile(r"[a-z]{2}(-[a-z]+)+-\d")


def _leaves(node: Any) -> list[str]:
    if isinstance(node, dict):
        return [leaf for key, value in node.items() if key != "//" for leaf in _leaves(value)]
    if isinstance(node, list):
        return [leaf for value in node for leaf in _leaves(value)]
    return [node] if isinstance(node, str) else []


def _identifiers(path: Path) -> set[str]:
    segments = {
        segment
        for leaf in _leaves(json.loads(path.read_text(encoding="utf-8")))
        for segment in re.split(r"[:/]", leaf)
    }
    return {
        segment for segment in segments
        if len(segment) >= 6 and re.search(r"\d", segment) and not REGION.fullmatch(segment)
    }


def test_identificador_do_tfvars_privado_nao_aparece_em_arquivo_publico() -> None:
    location = os.environ.get(PRIVATE_TFVARS)
    if not location:
        pytest.skip(f"{PRIVATE_TFVARS}=unset")
    private = Path(location)
    assert private.is_file(), f"{PRIVATE_TFVARS}=missing"
    sources = [private, *(private.with_name(name) for name in PRIVATE_SIBLINGS)]
    identifiers = set().union(*(_identifiers(path) for path in sources if path.is_file()))
    leaked = sorted(
        f"path={name} sha256={hashlib.sha256(token.encode()).hexdigest()[:12]}"
        for name in PUBLIC_FILES
        for token in identifiers
        if token in (REPO_ROOT / name).read_text(encoding="utf-8")
    )

    assert identifiers, "private_tfvars=without_identifiers"
    assert leaked == [], leaked
