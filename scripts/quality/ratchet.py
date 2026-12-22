"""Ratchet de baselines de qualidade: violações só encolhem e scores só sobem."""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

logger = logging.getLogger("ratchet")

Kind = Literal["violations", "scores"]
Status = Literal["regression", "stale"]

_DEFAULT_BASELINE_DIR = Path("quality/baselines")
_LINE_NUMBER = re.compile(r"^\d+$|:\d+(:\d+)?$")
_KEY_PARTS = 3
_MAX_SCORE = 100.0
_EXIT_OK = 0
_EXIT_FAILED = 1
_EXIT_CONFIG = 2
_SCORE_DIGITS = 2
_ACCEPTED_FIELDS = 4
_FIX_REGRESSION = (
    "corrija as violações novas; crescer a baseline exige RATCHET_ACCEPT_REGRESSION=1 "
    "e justificativa no PR"
)
_FIX_BASE_REGRESSION = (
    "corrija a violação ou adicione '<tool> <chave> <contagem ou piso de score> <motivo>' em "
    "quality/accepted-regressions.txt neste PR"
)
_ACCEPTED_VALUE: dict[Kind, str] = {"violations": "<count>", "scores": "<score-floor>"}


class RatchetError(Exception):
    """Entrada, baseline ou modo inválido; o check não pode decidir."""


@dataclass(frozen=True)
class Finding:
    status: Status
    key: str
    baseline: float
    current: float


@dataclass(frozen=True)
class Options:
    mode: str
    tool: str
    kind: Kind
    current: str
    baseline_dir: Path
    tolerance: float
    accept_regression: bool
    update_command: str
    base_baseline: Path | None = None
    accepted: Path | None = None
    base_accepted: Path | None = None


def _validate_key(key: str) -> None:
    parts = key.split("::")
    if len(parts) != _KEY_PARTS or not all(parts):
        raise RatchetError(f"invalid_key key={key} expected=path::rule::symbol")
    if any(_LINE_NUMBER.search(part) for part in parts):
        raise RatchetError(f"line_number_in_key key={key}")


def parse_violations(text: str) -> dict[str, int]:
    """Args: uma chave path::rule::symbol por linha.
    Returns: contagem por chave.
    Raises: RatchetError em chave inválida ou com número de linha.
    """
    keys = [line.strip() for line in text.splitlines() if line.strip()]
    for key in keys:
        _validate_key(key)
    return dict(Counter(keys))


def _parse_score_line(line: str) -> tuple[str, float]:
    key, _, raw = line.rpartition(" ")
    try:
        score = float(raw)
    except ValueError:
        score = -1.0
    if not key.strip() or not 0.0 <= score <= _MAX_SCORE:
        raise RatchetError(f"invalid_score_line line={line!r} expected='<key> <0..100>'")
    return key.strip(), round(score, _SCORE_DIGITS)


def parse_scores(text: str) -> dict[str, float]:
    """Args: linhas '<chave> <score 0..100>'.
    Returns: score por chave.
    Raises: RatchetError em linha inválida ou chave duplicada.
    """
    scores: dict[str, float] = {}
    for line in filter(None, (raw.strip() for raw in text.splitlines())):
        key, score = _parse_score_line(line)
        if key in scores:
            raise RatchetError(f"duplicate_score key={key}")
        scores[key] = score
    return scores


def compare_violations(
    baseline: Mapping[str, float], current: Mapping[str, float]
) -> list[Finding]:
    """Returns: regressões (contagem subiu) e stale (contagem caiu), ordenados por chave."""
    findings: list[Finding] = []
    for key in sorted(baseline.keys() | current.keys()):
        before, now = baseline.get(key, 0), current.get(key, 0)
        if now > before:
            findings.append(Finding("regression", key, before, now))
        elif now < before:
            findings.append(Finding("stale", key, before, now))
    return findings


def compare_scores(
    baseline: Mapping[str, float], current: Mapping[str, float], tolerance: float
) -> list[Finding]:
    """Returns: regressões (score caiu além da tolerância) e stale (nova ou removida); subida só avisa."""
    findings: list[Finding] = []
    for key in sorted(baseline.keys() | current.keys()):
        if key not in baseline or key not in current:
            findings.append(Finding("stale", key, baseline.get(key, 0), current.get(key, 0)))
        elif current[key] < baseline[key] - tolerance:
            findings.append(Finding("regression", key, baseline[key], current[key]))
        elif current[key] > baseline[key] + tolerance:
            logger.warning(
                "ratchet_score_up key=%s baseline=%s current=%s",
                key,
                _fmt(baseline[key]),
                _fmt(current[key]),
            )
    return findings


def _baseline_path(options: Options) -> Path:
    return options.baseline_dir / f"{options.tool}.json"


def _load_baseline(options: Options, path: Path | None = None) -> dict[str, float]:
    path = path or _baseline_path(options)
    if not path.is_file():
        raise RatchetError(
            f"baseline_missing tool={options.tool} path={path} fix=RATCHET_MODE=init"
        )
    data = cast("dict[str, object]", json.loads(path.read_text(encoding="utf-8")))
    if data.get("kind") != options.kind or data.get("tool") != options.tool:
        raise RatchetError(
            f"baseline_mismatch path={path} kind={data.get('kind')} expected={options.kind}"
        )
    return cast("dict[str, float]", data["entries"])


def _write_baseline(options: Options, entries: Mapping[str, float]) -> None:
    rounded = {key: round(value, _SCORE_DIGITS) for key, value in sorted(entries.items())}
    payload = {"tool": options.tool, "kind": options.kind, "entries": rounded}
    path = _baseline_path(options)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    logger.info("ratchet_written tool=%s path=%s entries=%d", options.tool, path, len(rounded))


def _read_current(options: Options) -> dict[str, float]:
    raw = sys.stdin.read() if options.current == "-" else Path(options.current).read_text("utf-8")
    if options.kind == "scores":
        return parse_scores(raw)
    return dict(parse_violations(raw))


def _compare(options: Options, baseline: Mapping[str, float], current: Mapping[str, float]):
    if options.kind == "scores":
        return compare_scores(baseline, current, options.tolerance)
    return compare_violations(baseline, current)


def _fmt(value: float) -> str:
    return f"{value:g}"


def _report(options: Options, findings: Sequence[Finding]) -> None:
    for finding in findings:
        logger.error(
            "ratchet_%s tool=%s key=%s baseline=%s current=%s",
            finding.status,
            options.tool,
            finding.key,
            _fmt(finding.baseline),
            _fmt(finding.current),
        )
    regressions = sum(finding.status == "regression" for finding in findings)
    logger.error(
        'ratchet_failed tool=%s regressions=%d stale=%d fix_regression="%s" fix_stale="%s"',
        options.tool,
        regressions,
        len(findings) - regressions,
        _FIX_REGRESSION,
        options.update_command,
    )


def _accepted_value(text: str, kind: Kind) -> float | None:
    if kind == "violations":
        return float(text) if text.isdigit() and int(text) >= 1 else None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if 0 <= value <= _MAX_SCORE else None


def _accepted_line(raw: str, path: Path, tool: str, kind: Kind) -> tuple[str, float] | None:
    line = raw.strip()
    if not line or line.startswith("#"):
        return None
    fields = line.split(maxsplit=_ACCEPTED_FIELDS - 1)
    if len(fields) == _ACCEPTED_FIELDS and fields[0] != tool:
        return None
    value = _accepted_value(fields[2], kind) if len(fields) == _ACCEPTED_FIELDS else None
    if value is None:
        raise RatchetError(
            f"accepted_invalid path={path} line={raw!r} "
            f"expected='<tool> <key> {_ACCEPTED_VALUE[kind]} <reason>'"
        )
    return fields[1], value


def _accepted_entries(path: Path | None, tool: str, kind: Kind) -> set[tuple[str, float]]:
    if path is None or not path.is_file():
        return set()
    lines = path.read_text(encoding="utf-8").splitlines()
    return {entry for raw in lines if (entry := _accepted_line(raw, path, tool, kind)) is not None}


def load_accepted(
    path: Path | None, tool: str, base: Path | None = None, kind: Kind = "violations"
) -> dict[str, float]:
    """Args: aceites do PR, ferramenta, aceites da base (linhas herdadas não valem) e kind.
    Returns: por chave, a contagem máxima (violations) ou o piso de score (scores) aceitos.
    Raises: RatchetError em linha da ferramenta sem motivo ou com valor inválido para o kind.
    """
    added = _accepted_entries(path, tool, kind) - _accepted_entries(base, tool, kind)
    most_lenient = min if kind == "scores" else max
    accepted: dict[str, float] = {}
    for key, value in added:
        accepted[key] = most_lenient(value, accepted.get(key, value))
    return accepted


def _is_accepted(finding: Finding, accepted: Mapping[str, float], kind: Kind) -> bool:
    if finding.key not in accepted:
        return False
    if kind == "scores":
        return finding.current >= accepted[finding.key]
    return finding.current <= accepted[finding.key]


def _base_regressions(options: Options, current: Mapping[str, float]) -> list[Finding]:
    path = options.base_baseline
    if path is None or not path.is_file():
        return []
    accepted = load_accepted(options.accepted, options.tool, options.base_accepted, options.kind)
    found = _compare(options, _load_baseline(options, path), current)
    return [
        f for f in found if f.status == "regression" and not _is_accepted(f, accepted, options.kind)
    ]


def _check(options: Options) -> int:
    current = _read_current(options)
    findings = _compare(options, _load_baseline(options), current)
    seen = {finding.key for finding in findings}
    against_base = [f for f in _base_regressions(options, current) if f.key not in seen]
    if against_base:
        _report(options, against_base)
        logger.error('ratchet_base_regression tool=%s fix="%s"', options.tool, _FIX_BASE_REGRESSION)
    if findings:
        _report(options, findings)
    if findings or against_base:
        return _EXIT_FAILED
    logger.info("ratchet_ok tool=%s entries=%d", options.tool, len(current))
    return _EXIT_OK


def _updated_entries(
    options: Options, baseline: Mapping[str, float], current: Mapping[str, float]
) -> Mapping[str, float]:
    # The tolerance absorbs noise in check; without an explicit accept, a score only rises, so
    # repeated updates cannot walk the floor down one tolerance at a time.
    if options.kind != "scores" or options.accept_regression:
        return current
    return {key: max(value, baseline.get(key, value)) for key, value in current.items()}


def _update(options: Options) -> int:
    current = _read_current(options)
    baseline = _load_baseline(options)
    findings = _compare(options, baseline, current)
    regressions = [finding for finding in findings if finding.status == "regression"]
    if regressions and not options.accept_regression:
        _report(options, regressions)
        logger.error(
            "ratchet_update_refused tool=%s regressions=%d", options.tool, len(regressions)
        )
        return _EXIT_FAILED
    _write_baseline(options, _updated_entries(options, baseline, current))
    return _EXIT_OK


def _init(options: Options) -> int:
    if _baseline_path(options).exists():
        raise RatchetError(
            f"baseline_exists path={_baseline_path(options)} fix=RATCHET_MODE=update"
        )
    _write_baseline(options, _read_current(options))
    return _EXIT_OK


def _parse_args(argv: Sequence[str]) -> Options:
    parser = argparse.ArgumentParser(description="Ratchet de baselines de qualidade.")
    parser.add_argument("mode", choices=("check", "update", "init"))
    parser.add_argument("--tool", required=True)
    parser.add_argument("--kind", choices=("violations", "scores"), default="violations")
    parser.add_argument("--current", required=True, help="arquivo ou '-' para stdin")
    parser.add_argument("--baseline-dir", type=Path, default=_DEFAULT_BASELINE_DIR)
    parser.add_argument("--tolerance", type=float, default=0.0)
    parser.add_argument("--accept-regression", action="store_true")
    parser.add_argument("--update-command", default="RATCHET_MODE=update bash <check>")
    parser.add_argument("--base-baseline", type=Path, help="baseline da branch base (CI)")
    parser.add_argument("--accepted", type=Path, help="arquivo de regressões aceitas")
    parser.add_argument("--base-accepted", type=Path, help="aceites da branch base")
    args = parser.parse_args(list(argv))
    return Options(
        mode=args.mode,
        tool=args.tool,
        kind=args.kind,
        current=args.current,
        baseline_dir=args.baseline_dir,
        tolerance=args.tolerance,
        accept_regression=args.accept_regression,
        update_command=args.update_command,
        base_baseline=args.base_baseline,
        accepted=args.accepted,
        base_accepted=args.base_accepted,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Args: argv da CLI (default sys.argv[1:]).
    Returns: 0 ok, 1 ratchet violado, 2 configuração inválida.
    """
    options = _parse_args(sys.argv[1:] if argv is None else argv)
    handlers = {"check": _check, "update": _update, "init": _init}
    try:
        return handlers[options.mode](options)
    except RatchetError as exc:
        logger.error("ratchet_config_error %s", exc)
        return _EXIT_CONFIG


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
