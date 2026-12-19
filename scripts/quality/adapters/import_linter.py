"""Converte contratos quebrados do import-linter em chaves de ratchet por import."""

from __future__ import annotations

import argparse
import contextlib
import importlib.util
import logging
import os
import sys
from itertools import product
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from importlinter.application.use_cases import create_report, read_user_options
from importlinter.application.user_options import InvalidUserOptions
from importlinter.configuration import configure
from importlinter.contracts.forbidden import ForbiddenContract
from importlinter.contracts.independence import IndependenceContract
from importlinter.contracts.layers import LayersContract
from importlinter.domain.contract import registry

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence

    from importlinter.application.ports.reporting import Report
    from importlinter.domain.contract import ContractCheck

logger = logging.getLogger("import_linter")

_EXIT_OK = 0
_EXIT_CONFIG = 2
_CONTRACT_TYPES = {
    "forbidden": ForbiddenContract,
    "layers": LayersContract,
    "independence": IndependenceContract,
}

Link = dict[str, Any]
Pair = tuple[str, str]


class AdapterError(Exception):
    """Configuração ou resultado do import-linter que não vira chave de ratchet."""


def _detailed_pairs(chain: Mapping[str, list[Link]]) -> set[Pair]:
    importers = [
        chain["chain"][0]["importer"],
        *(link["importer"] for link in chain["extra_firsts"]),
    ]
    imported = [
        chain["chain"][-1]["imported"],
        *(link["imported"] for link in chain["extra_lasts"]),
    ]
    return set(product(importers, imported))


def _chain_pairs(chain: list[Link] | Mapping[str, list[Link]]) -> set[Pair]:
    if isinstance(chain, list):
        return {(chain[0]["importer"], chain[-1]["imported"])}
    return _detailed_pairs(chain)


def import_pairs(metadata: Mapping[str, Any]) -> set[Pair]:
    """Returns: pares (módulo importador, módulo proibido) das cadeias de um contrato quebrado."""
    groups = cast("list[dict[str, Any]]", metadata.get("invalid_chains", []))
    groups += cast("list[dict[str, Any]]", metadata.get("invalid_dependencies", []))
    pairs: set[Pair] = set()
    for group in groups:
        for chain in group.get("chains", group.get("routes", [])):
            pairs |= _chain_pairs(chain)
    return pairs


def module_path(module: str) -> str:
    """Args: nome de módulo interno.
    Returns: caminho POSIX do arquivo, relativo ao diretório atual.
    Raises: AdapterError se o pacote raiz não for encontrado.
    """
    root, _, rest = module.partition(".")
    spec = importlib.util.find_spec(root)
    if spec is None or not spec.submodule_search_locations:
        raise AdapterError(f"package_not_found module={module}")
    base = Path(next(iter(spec.submodule_search_locations)), *filter(None, rest.split(".")))
    candidate = base.parent / f"{base.name}.py"
    path = candidate if rest and candidate.is_file() else base / "__init__.py"
    return Path(os.path.relpath(path)).as_posix()


def contract_keys(
    contract_id: str, check: ContractCheck, locate: Callable[[str], str] = module_path
) -> list[str]:
    """Returns: chaves `arquivo::contrato::importador->importado` ordenadas.
    Raises: AdapterError se o contrato quebrou sem cadeia de import extraível.
    """
    if check.kept:
        return []
    pairs = import_pairs(check.metadata)
    if not pairs:
        raise AdapterError(f"broken_contract_without_imports contract={contract_id}")
    return sorted(f"{locate(src)}::{contract_id}::{src}->{dst}" for src, dst in pairs)


def _selected(contract_ids: Sequence[str], exclude: Iterable[str]) -> tuple[str, ...]:
    excluded = set(exclude)
    unknown = sorted(excluded - set(contract_ids))
    if unknown:
        raise AdapterError(f"unknown_contract ids={','.join(unknown)}")
    selected = tuple(cid for cid in contract_ids if cid not in excluded)
    if not selected:
        raise AdapterError("no_contract_selected")
    return selected


def build_report(config: str, exclude: Iterable[str]) -> Report:
    """Raises: AdapterError, InvalidUserOptions ou ValueError em configuração inválida."""
    configure()
    for type_name, contract_class in _CONTRACT_TYPES.items():
        registry.register(contract_class, type_name)
    options = read_user_options(config)
    ids = [str(contract["id"]) for contract in options.contracts_options]
    with contextlib.redirect_stdout(sys.stderr):
        report = create_report(options, limit_to_contracts=_selected(ids, exclude), cache_dir=None)
    if report.could_not_run:
        names = ",".join(sorted(report.invalid_contract_options))
        raise AdapterError(f"invalid_contract_options contracts={names}")
    return report


def keys(report: Report) -> list[str]:
    """Returns: chaves de todos os contratos quebrados do relatório, ordenadas."""
    return sorted(
        key
        for contract, check in report.get_contracts_and_checks()
        for key in contract_keys(str(contract.contract_options["id"]), check)
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Args: argv da CLI (default sys.argv[1:]).
    Returns: 0 com chaves no stdout, 2 em configuração inválida.
    """
    parser = argparse.ArgumentParser(description="Chaves de ratchet do import-linter.")
    parser.add_argument("--config", default=".importlinter")
    parser.add_argument("--exclude", action="append", default=[], help="id de contrato")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        found = keys(build_report(args.config, args.exclude))
    except (AdapterError, InvalidUserOptions, FileNotFoundError, ValueError) as exc:
        logger.error("import_linter_config_error error=%s", exc)
        return _EXIT_CONFIG
    sys.stdout.write("".join(f"{key}\n" for key in found))
    return _EXIT_OK


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
