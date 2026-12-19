"""Converte o relatório JSON do gremlins (schema 1) em score de mutação por pacote Go."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections import Counter, defaultdict
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger("gremlins_adapter")

_SCHEMA_VERSION = 1
_KILLED = frozenset({"KILLED", "TIMED OUT", "RUN TIMED OUT"})
_ALIVE = frozenset({"LIVED", "NOT COVERED"})
_EXCLUDED = frozenset({"NOT VIABLE", "SKIPPED"})
_INCOMPLETE = frozenset({"ERRORED", "FLAKY", "RUNNABLE"})
_PERCENT = 100
_DIGITS = 2
_EXIT_OK = 0
_EXIT_ERROR = 2


class GremlinsError(Exception):
    """Relatório do gremlins que impede um score confiável."""


def _mutations(report: dict[str, object]) -> list[dict[str, str]]:
    files = cast("list[dict[str, object]]", report.get("files") or [])
    return [m for f in files for m in cast("list[dict[str, str]]", f.get("mutations") or [])]


def _tally(report: dict[str, object]) -> dict[str, Counter[str]]:
    prefix = f"{report['go_module']}/"
    tally: dict[str, Counter[str]] = defaultdict(Counter)
    for mutation in _mutations(report):
        package, status = mutation["package"], mutation["status"]
        if not package.startswith(prefix):
            raise GremlinsError(f"gremlins_foreign_package package={package}")
        if status in _INCOMPLETE:
            raise GremlinsError(f"gremlins_incomplete package={package} status={status}")
        if status not in _KILLED | _ALIVE | _EXCLUDED:
            raise GremlinsError(f"gremlins_status_unknown package={package} status={status}")
        tally[package][status] += 1
    return tally


def score_lines(report_json: str, module_dir: str) -> list[str]:
    """Args: relatório `gremlins unleash --output`; diretório do módulo Go no repo.
    Returns: '<dir>::gremlins::<pacote> <score>', score = (killed+timeouts)/(total-inviáveis).
    Raises: GremlinsError em schema diferente, execução incompleta ou relatório vazio.
    """
    report = cast("dict[str, object]", json.loads(report_json))
    if report.get("schema_version") != _SCHEMA_VERSION:
        raise GremlinsError(f"gremlins_schema version={report.get('schema_version')}")
    tally = _tally(report)
    if not tally:
        raise GremlinsError("gremlins_no_mutants")
    lines: list[str] = []
    for package, counts in sorted(tally.items()):
        tested = sum(counts.values()) - sum(counts[status] for status in _EXCLUDED)
        if tested == 0:
            continue
        score = round(sum(counts[s] for s in _KILLED) * _PERCENT / tested, _DIGITS)
        relative = package.removeprefix(f"{report['go_module']}/")
        lines.append(f"{module_dir}/{relative}::gremlins::{package} {score:g}")
    return lines


def main(argv: Sequence[str] | None = None) -> int:
    """Args: argv da CLI (default sys.argv[1:]); relatório na entrada padrão.
    Returns: 0 ok, 2 relatório inválido ou incompleto.
    """
    parser = argparse.ArgumentParser(description="Adapter do gremlins para o ratchet.")
    parser.add_argument("--module-dir", required=True, help="diretório do go.mod no repo")
    args = parser.parse_args(sys.argv[1:] if argv is None else list(argv))
    try:
        lines = score_lines(sys.stdin.read(), args.module_dir)
    except GremlinsError as exc:
        logger.error("gremlins_adapter_error %s", exc)
        return _EXIT_ERROR
    sys.stdout.write("".join(f"{line}\n" for line in lines))
    return _EXIT_OK


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
