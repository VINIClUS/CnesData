"""Roda o CrossHair por função contratada e converte contraexemplos em chaves de ratchet."""

from __future__ import annotations

import argparse
import json
import logging
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

logger = logging.getLogger("crosshair_adapter")

MODULES = (
    "cnes_domain.kernel.competencia",
    "cnes_domain.kernel.validators",
    "cnes_domain.control_plane.ids",
    "cnes_domain.control_plane.transitions",
    "cnes_domain.control_plane.dispatch_identity",
)
TARGETS = frozenset(
    {
        "cnes_domain.kernel.competencia.quinto_dia_util",
        "cnes_domain.kernel.competencia.sexto_dia_util",
        "cnes_domain.kernel.validators.validate_competencia",
        "cnes_domain.kernel.validators.require_competencia",
        "cnes_domain.control_plane.transitions._legal_job_edge",
        "cnes_domain.control_plane.transitions._legal_run_edge",
        "cnes_domain.control_plane.transitions._legal_unit_edge",
    }
)
# CrossHair missed their seeded bugs within the nightly budget; the contracts only act at runtime.
RUNTIME_ONLY = frozenset(
    {
        "cnes_domain.kernel.competencia.janela_valida",
        "cnes_domain.kernel.validators.validate_cpf",
        "cnes_domain.kernel.validators.validate_cns",
        "cnes_domain.control_plane.dispatch_identity.require_dispatch_id",
        "cnes_domain.control_plane.ids.run_dependency_key",
    }
)
_SEED = """
import icontract


@icontract.ensure(lambda result: result < 10)
def semeada(n: int) -> int:
    return n % 11
"""
_CHECK = ("check", "--analysis_kind=icontract")
_REPORT_ALL = "--report_all"
# lru_cache-wrapped functions report ":0: error:" with no file before the line number.
_COUNTEREXAMPLE = re.compile(r"^.*:\d+: error: ", re.MULTILINE)
_NO_TARGETS = "contain no checkable functions"
# Only printed with --report_all; rc=0 even though no path reached the postconditions.
_PRE_UNSAT = "Unable to meet precondition"
_WALL_FACTOR = 10
_BUDGET_SECONDS = range(1, 601)
_WALL_SLACK = 60.0
_EXIT_OK = 0
_EXIT_CONFIG = 2
_FOUND = 1


class CrosshairError(Exception):
    """CrossHair quebrou, estourou o tempo ou não analisou um alvo; o gate não pode decidir."""


@dataclass(frozen=True)
class Target:
    module: str
    qualname: str
    path: str

    @property
    def name(self) -> str:
        """Returns: alvo no formato que o `crosshair check` aceita."""
        return f"{self.module}.{self.qualname}"

    @property
    def key(self) -> str:
        """Returns: chave de ratchet path::crosshair::qualname."""
        return f"{self.path}::crosshair::{self.qualname}"


def counterexamples(output: str) -> int:
    """Returns: número de linhas `[arquivo]:<linha>: error:` na saída do CrossHair."""
    return len(_COUNTEREXAMPLE.findall(output))


def _module_of(name: str, modules: Sequence[str]) -> str:
    owners = [module for module in modules if name.startswith(f"{module}.")]
    if not owners:
        raise CrosshairError(f"crosshair_target_unknown_module target={name}")
    return max(owners, key=len)


def _relative(filename: str, root: Path) -> str:
    try:
        return Path(filename).resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        raise CrosshairError(f"crosshair_target_outside_root path={filename}") from None


def checked_targets(
    listing: str, root: Path, modules: Sequence[str] = MODULES
) -> dict[str, Target]:
    """Args: JSON de `crosshair check --list_targets --json`, raiz do repo e módulos.
    Returns: alvos que o CrossHair analisa, por nome.
    Raises: CrosshairError em alvo fora da raiz ou de módulo desconhecido.
    """
    entries = cast("list[dict[str, object]]", json.loads(listing)["targets"])
    found: dict[str, Target] = {}
    for entry in entries:
        name = str(entry["name"])
        if entry["checked"] is True:
            module = _module_of(name, modules)
            path = _relative(str(entry["filename"]), root)
            found[name] = Target(module, name.removeprefix(f"{module}."), path)
    return found


def require_expected(found: Mapping[str, Target], expected: frozenset[str] = TARGETS) -> None:
    """Raises: CrosshairError se um alvo esperado não é analisado ou um contrato novo não está
    na lista (o orçamento do nightly é por alvo listado).
    """
    missing = sorted(expected - found.keys())
    if missing:
        raise CrosshairError(f"crosshair_target_unchecked targets={','.join(missing)}")
    unlisted = sorted(found.keys() - expected - RUNTIME_ONLY)
    if unlisted:
        raise CrosshairError(f"crosshair_target_unlisted targets={','.join(unlisted)}")


def _run(args: Sequence[str], label: str, timeout: float) -> tuple[int, str]:
    binary = shutil.which("crosshair")
    if binary is None:
        raise CrosshairError("crosshair_missing fix='uv sync --all-packages'")
    try:
        result = subprocess.run(
            [binary, *args], capture_output=True, text=True, timeout=timeout, check=False
        )
    except subprocess.TimeoutExpired:
        raise CrosshairError(f"crosshair_timeout target={label} wall={timeout:g}") from None
    found = counterexamples(result.stdout)
    if not _clean_exit(result, found):
        output = result.stdout + result.stderr
        logger.error("crosshair_output target=%s rc=%d\n%s", label, result.returncode, output)
        raise CrosshairError(f"crosshair_crashed target={label} rc={result.returncode}")
    return found, result.stdout


def _clean_exit(result: subprocess.CompletedProcess[str], found: int) -> bool:
    if "Traceback" in result.stderr or _NO_TARGETS in result.stdout + result.stderr:
        return False
    # rc=1 also covers an uncaught exception, so it only counts with a counterexample line.
    return result.returncode == (_FOUND if found else _EXIT_OK)


def _wall(budget: int) -> float:
    return budget * _WALL_FACTOR + _WALL_SLACK


def _budget(raw: str) -> int:
    if not (raw.isascii() and raw.isdecimal()) or int(raw) not in _BUDGET_SECONDS:
        raise CrosshairError(f"crosshair_budget_invalid budget={raw!r} expected=1..600")
    return int(raw)


def list_targets(modules: Sequence[str] = MODULES) -> str:
    """Returns: JSON de `crosshair check --list_targets --json` dos módulos (sem resolver).
    Raises: CrosshairError se o CrossHair quebra.
    """
    _, listing = _run([*_CHECK, "--list_targets", "--json", *modules], "list_targets", _wall(1))
    return listing


def check_target(target: Target, budget: int) -> list[str]:
    """Args: alvo e orçamento em segundos de CPU por condição.
    Returns: uma ocorrência da chave do alvo por contraexemplo.
    Raises: CrosshairError se o CrossHair quebra, estoura o tempo de parede ou não satisfaz
    a pré-condição do alvo.
    """
    started = time.monotonic()
    args = [*_CHECK, _REPORT_ALL, f"--per_condition_timeout={budget}", target.name]
    found, output = _run(args, target.name, _wall(budget))
    if _PRE_UNSAT in output:
        raise CrosshairError(f"crosshair_precondition_unmet target={target.name}")
    elapsed = time.monotonic() - started
    logger.info("crosshair_target target=%s found=%d elapsed=%.1f", target.name, found, elapsed)
    return [target.key] * found


def check_seed(budget: int) -> None:
    """Raises: CrosshairError se o CrossHair não acha o contrato violado semeado."""
    with tempfile.TemporaryDirectory() as workdir:
        seed = Path(workdir) / "crosshair_seed.py"
        seed.write_text(_SEED, encoding="utf-8")
        args = [*_CHECK, _REPORT_ALL, f"--per_condition_timeout={budget}", str(seed)]
        found, _ = _run(args, str(seed), _wall(budget))
    if not found:
        raise CrosshairError("crosshair_seed_not_found")
    logger.info("crosshair_seed_found")


def main(argv: Sequence[str] | None = None) -> int:
    """Args: argv da CLI (`--budget`: inteiro de 1 a 600 s de CPU por condição de cada alvo).
    Returns: 0 com as chaves no stdout, 2 se o orçamento é inválido ou o CrossHair não decidiu.
    """
    parser = argparse.ArgumentParser(description="CrossHair por função contratada.")
    parser.add_argument("--budget", required=True)
    raw = str(parser.parse_args(sys.argv[1:] if argv is None else argv).budget)
    try:
        budget = _budget(raw)
        check_seed(budget)
        found = checked_targets(list_targets(), Path.cwd())
        require_expected(found)
        keys = [key for name in sorted(TARGETS) for key in check_target(found[name], budget)]
    except CrosshairError as exc:
        logger.error("crosshair_failed %s", exc)
        return _EXIT_CONFIG
    sys.stdout.write("".join(f"{key}\n" for key in keys))
    return _EXIT_OK


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
