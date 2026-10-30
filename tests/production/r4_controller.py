"""API conservadora de recuperação R4 ainda sem implementação."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any


def main(arguments: list[str] | None = None) -> dict[str, Any]:
    """Args: arguments: argumentos públicos da CLI.
    Returns: resultado HELD sem executar recuperação.
    Raises: SystemExit em sintaxe inválida da CLI.
    """
    parser = argparse.ArgumentParser(description="Recuperação R4 ainda indisponível")
    parser.add_argument("mode", choices=("supervise", "recover"))
    parser.add_argument("--authority", required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--output", required=True)
    parser.parse_args(arguments)
    return {"status": "HELD", "reason": "recovery_unimplemented"}


if __name__ == "__main__":
    sys.stdout.write(json.dumps(main()) + "\n")
    raise SystemExit(2)
