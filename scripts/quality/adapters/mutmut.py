"""Stage, mutante semeado e score por módulo do mutmut para o ratchet `--kind scores`."""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import subprocess
import sys
import tomllib
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

logger = logging.getLogger("mutmut_adapter")

_KILLED = frozenset({"killed", "timeout", "caught by type check"})
_ALIVE = frozenset({"survived", "no tests", "suspicious"})
_EXCLUDED = frozenset({"skipped"})
_INCOMPLETE = frozenset({"not checked", "check was interrupted by user", "segfault"})
_FUNCTION_PREFIXES = ("x_", "xǁ")
_STATS_FAILED = "failed to collect stats"
_PERCENT = 100
_DIGITS = 2
_EXIT_OK = 0
_EXIT_ERROR = 2


class MutmutError(Exception):
    """Saída do mutmut, stage ou semente que impede um score confiável."""


@dataclass(frozen=True)
class Seed:
    file: str
    anchor: str
    mutated: str
    tests: str


@dataclass(frozen=True)
class Shard:
    name: str
    package: str
    repo_root: str
    seed: Seed

    @property
    def pattern(self) -> str:
        return f"{self.package}.*"


SHARDS: dict[str, Shard] = {
    "cnes_domain": Shard(
        name="cnes_domain",
        package="cnes_domain",
        repo_root="packages/cnes_domain/src/cnes_domain",
        seed=Seed(
            file="competencia.py",
            anchor="        if dia.weekday() < 5 and dia not in _BR:",
            mutated="        if dia.weekday() < 6 and dia not in _BR:",
            tests="packages/cnes_domain/tests/test_competencia.py",
        ),
    ),
    "data_processor": Shard(
        name="data_processor",
        package="data_processor",
        repo_root="apps/data_processor/src/data_processor",
        seed=Seed(
            file="pipeline/delta_reconstruction.py",
            anchor='    delete_keys = tagged.filter(pl.col("_op") == "D").get_column(_KEY).to_list()',
            mutated='    delete_keys = tagged.filter(pl.col("_op") == "U").get_column(_KEY).to_list()',
            tests="apps/data_processor/tests/pipeline/test_delta_reconstruction.py",
        ),
    ),
}


def _parse_results(text: str) -> dict[str, str]:
    statuses: dict[str, str] = {}
    for line in filter(None, (raw.strip() for raw in text.splitlines())):
        name, _, status = line.rpartition(": ")
        if not name:
            raise MutmutError(f"mutmut_result_line line={line!r}")
        statuses[name] = status
    return statuses


def _module(mutant: str) -> str:
    parts = mutant.split(".")
    for index, part in enumerate(parts):
        if part.startswith(_FUNCTION_PREFIXES):
            return ".".join(parts[:index])
    raise MutmutError(f"mutmut_mutant_name name={mutant}")


def _owned(module: str, shard: Shard) -> bool:
    return module == shard.package or module.startswith(f"{shard.package}.")


def _tally(statuses: dict[str, str], shard: Shard) -> dict[str, Counter[str]]:
    tally: dict[str, Counter[str]] = defaultdict(Counter)
    for mutant, status in statuses.items():
        module = _module(mutant)
        if not _owned(module, shard):
            continue
        if status in _INCOMPLETE:
            raise MutmutError(f"mutmut_incomplete shard={shard.name} mutant={mutant}")
        if status not in _KILLED | _ALIVE | _EXCLUDED:
            raise MutmutError(f"mutmut_status_unknown mutant={mutant} status={status}")
        tally[module][status] += 1
    return tally


def _score(counts: Counter[str]) -> float | None:
    tested = sum(counts.values()) - sum(counts[status] for status in _EXCLUDED)
    if tested == 0:
        return None
    killed = sum(counts[status] for status in _KILLED)
    return round(killed * _PERCENT / tested, _DIGITS)


def _module_file(module: str, shard: Shard, repo: Path) -> str:
    relative = PurePosixPath(shard.repo_root, *module.split(".")[1:])
    module_file = None if module == shard.package else relative.with_suffix(".py")
    if module_file is not None and (repo / module_file).is_file():
        return module_file.as_posix()
    package_init = relative / "__init__.py"
    if (repo / package_init).is_file():
        return package_init.as_posix()
    raise MutmutError(f"mutmut_module_file_missing module={module} root={shard.repo_root}")


def score_lines(results: str, shard: Shard, repo: Path) -> list[str]:
    """Args: saída de `mutmut results --all true`, shard e raiz do repo.
    Returns: '<arquivo>::mutmut::<módulo> <score>' por módulo, score = (killed+timeout)/(total-skipped).
    Raises: MutmutError em execução incompleta, status desconhecido ou shard sem mutantes.
    """
    tally = _tally(_parse_results(results), shard)
    if not tally:
        raise MutmutError(f"mutmut_no_mutants shard={shard.name}")
    lines: list[str] = []
    for module, counts in sorted(tally.items()):
        score = _score(counts)
        if score is not None:
            lines.append(f"{_module_file(module, shard, repo)}::mutmut::{module} {score:g}")
    return lines


def passthrough(baseline: str, shards: Iterable[Shard]) -> list[str]:
    """Args: JSON da baseline do mutmut e os shards medidos nesta execução.
    Returns: linhas de score da baseline cujas chaves pertencem a shards não medidos.
    """
    entries = cast("dict[str, float]", json.loads(baseline)["entries"])
    roots = tuple(f"{shard.repo_root}/" for shard in shards)
    return [
        f"{key} {value:g}" for key, value in sorted(entries.items()) if not key.startswith(roots)
    ]


_LS_FILES = ("git", "-c", "core.quotePath=false", "ls-files", "-z", "--cached", "--others")


def _tracked(repo: Path, paths: Sequence[str]) -> list[str]:
    command = [*_LS_FILES, "--exclude-standard", "--", *paths]
    result = subprocess.run(command, cwd=repo, capture_output=True, text=True, check=True)
    return [path for path in result.stdout.split("\0") if path]


def _copy(repo: Path, targets: dict[str, Path]) -> None:
    for relative, target in targets.items():
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(repo / relative, target)


def _shard_for(source_path: str) -> Shard:
    package = PurePosixPath(source_path).name
    shard = SHARDS.get(package)
    if shard is None or source_path != f"src/{package}":
        raise MutmutError(f"mutmut_source_without_shard source_path={source_path}")
    return shard


def build_stage(repo: Path, dest: Path) -> None:
    """Args: raiz do repo e diretório novo do stage.
    Raises: MutmutError se um source_path de [tool.mutmut] não corresponde a um shard.
    """
    config = tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))
    mutmut = cast("dict[str, list[str]]", config["tool"]["mutmut"])
    shards = [_shard_for(path) for path in mutmut["source_paths"]]
    files = _tracked(repo, ["pyproject.toml", *mutmut.get("also_copy", [])])
    _copy(repo, {relative: dest / relative for relative in files})
    for shard in shards:
        into, prefix = dest / "src" / shard.package, f"{shard.repo_root}/"
        sources = _tracked(repo, [shard.repo_root])
        _copy(repo, {relative: into / relative.removeprefix(prefix) for relative in sources})
    logger.info("mutmut_stage_built dest=%s shards=%d", dest, len(shards))


def apply_seed(stage: Path, shard: Shard) -> None:
    """Args: stage já montado e shard cujo canário recebe o mutante semeado à mão.
    Raises: MutmutError se a âncora não aparece exatamente uma vez.
    """
    path = stage / "src" / shard.package / shard.seed.file
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    hits = [index for index, line in enumerate(lines) if line.rstrip("\n") == shard.seed.anchor]
    if len(hits) != 1:
        raise MutmutError(f"mutmut_seed_anchor shard={shard.name} file={path} hits={len(hits)}")
    lines[hits[0]] = f"{shard.seed.mutated}\n"
    path.write_text("".join(lines), encoding="utf-8")


def seed_killed(output: str, shard: Shard) -> bool:
    """Returns: True se a coleta de stats do mutmut falhou num teste do canário semeado."""
    failed = f"FAILED {shard.seed.tests}::"
    return _STATS_FAILED in output and any(line.startswith(failed) for line in output.splitlines())


def _parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Adapter do mutmut para o ratchet.")
    parser.add_argument("command", choices=("scores", "passthrough", "stage", "seed", "seed-check"))
    parser.add_argument("--shard", action="append", choices=sorted(SHARDS), default=[])
    parser.add_argument("--dest", type=Path)
    return parser.parse_args(list(argv))


def _run(args: argparse.Namespace) -> int:
    shards = [SHARDS[name] for name in args.shard]
    if args.command == "stage":
        build_stage(Path.cwd(), args.dest)
    elif args.command == "seed":
        apply_seed(args.dest, shards[0])
    elif args.command == "seed-check" and not seed_killed(sys.stdin.read(), shards[0]):
        logger.error("mutmut_seed_survived shard=%s tests=%s", shards[0].name, shards[0].seed.tests)
        return _EXIT_ERROR
    elif args.command == "scores":
        sys.stdout.write(
            "".join(f"{line}\n" for line in score_lines(sys.stdin.read(), shards[0], Path.cwd()))
        )
    elif args.command == "passthrough":
        sys.stdout.write("".join(f"{line}\n" for line in passthrough(sys.stdin.read(), shards)))
    return _EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Args: argv da CLI (default sys.argv[1:]).
    Returns: 0 ok, 2 semente sobreviveu ou saída do mutmut inválida.
    """
    args = _parse_args(sys.argv[1:] if argv is None else argv)
    try:
        return _run(args)
    except MutmutError as exc:
        logger.error("mutmut_adapter_error %s", exc)
        return _EXIT_ERROR


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
