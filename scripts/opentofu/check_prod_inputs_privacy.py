"""Recusa identificador dos tfvars privados de prod em arquivo público do repositório."""

import hashlib
import json
import re
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
PRIVATE_SIBLINGS = ("deployer.tfvars.json", "prod-pinned.tfvars.json")
PUBLIC_FILES = (
    "infra/opentofu/env/prod/prod.tfvars.example.json",
    "infra/opentofu/env/deployer/deployer.tfvars.example.json",
    "tests/production/infra/_api_runtime_config_live.json",
    "tests/production/infra/_live_plan_digests.json",
    "tests/production/infra/_deployer_native.py",
    "tests/production/infra/_prod_inputs_native.py",
    "tests/production/infra/test_deployer_api_identity.py",
    "tests/production/infra/test_deployer_root.py",
    "tests/production/infra/test_prod_inputs.py",
    "tests/scripts/test_opentofu_prod_gates.py",
    "docs/runbooks/opentofu-prod-inputs.md",
)
REGION = re.compile(r"[a-z]{2}(-[a-z]+)+-\d")


def _leaves(node: Any) -> list[str]:
    if isinstance(node, dict):
        return [leaf for key, value in node.items() if key != "//" for leaf in _leaves(value)]
    if isinstance(node, list):
        return [leaf for value in node for leaf in _leaves(value)]
    return [node] if isinstance(node, str) else []


def identifiers(path: Path) -> set[str]:
    """Args: tfvars JSON privado.
    Returns: Segmentos (separados por ':' ou '/') com 6+ caracteres e dígito, exceto região.
    """
    segments = {
        segment
        for leaf in _leaves(json.loads(path.read_text(encoding="utf-8")))
        for segment in re.split(r"[:/]", leaf)
    }
    return {
        segment
        for segment in segments
        if len(segment) >= 6 and re.search(r"\d", segment) and not REGION.fullmatch(segment)
    }


def _leaks(tokens: set[str]) -> list[str]:
    return sorted(
        f"leak path={name} sha256={hashlib.sha256(token.encode()).hexdigest()[:12]}"
        for name in PUBLIC_FILES
        for token in tokens
        if token in (REPO_ROOT / name).read_text(encoding="utf-8")
    )


def _refuse(reason: str) -> int:
    sys.stderr.write(f"error privacy=refused reason={reason}\n")
    return 2


def main(argv: Sequence[str]) -> int:
    """Args: [caminho do prod.tfvars.json privado]; irmãos no mesmo diretório entram junto.
    Returns: 0 sem vazamento, 1 com vazamento, 2 para entrada inválida.
    """
    if len(argv) != 1:
        return _refuse("usage")
    private = Path(argv[0])
    if not private.is_file():
        return _refuse("private_tfvars_missing")
    sources = [private, *(private.with_name(name) for name in PRIVATE_SIBLINGS)]
    tokens = set().union(*(identifiers(path) for path in sources if path.is_file()))
    if not tokens:
        return _refuse("private_tfvars_without_identifiers")
    leaks = _leaks(tokens)
    sys.stdout.write("".join(f"{line}\n" for line in leaks))
    result = "fail" if leaks else "pass"
    sys.stdout.write(f"privacy result={result} leaks={len(leaks)}\n")
    return 1 if leaks else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
