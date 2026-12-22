"""Registro por tree do build e release.json do bundle de promoção."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from deploy.schema import validate

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

SCHEMA_PATH = Path(__file__).with_name("release.schema.json")
IMAGE_PLACEHOLDER = "${CENTRAL_API_IMAGE}"
_REFERENCE = re.compile(r"[a-z0-9.-]+(:[0-9]+)?(/[a-z0-9._-]+)+@sha256:[0-9a-f]{64}")
IMAGE_NAMES = ("central_api", "data_processor", "dashboard_dist")
_TREE = re.compile(r"[0-9a-f]{40}")
_PROD_TAG = re.compile(r"prod/(\d{4}-\d\d-\d\d)\.([1-9][0-9]*)")


class ReleaseError(ValueError):
    pass


def release_schema() -> dict[str, Any]:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def record_schema() -> dict[str, Any]:
    """Returns:
    Schema do registro por tree: o da release sem promotion_id.
    """
    schema = release_schema()
    schema["required"] = [name for name in schema["required"] if name != "promotion_id"]
    del schema["properties"]["promotion_id"]
    return schema


def build_record(tree: str, commit: str, images: dict[str, str]) -> dict[str, Any]:
    """Raises:
    ValidationError: tree, commit ou imagem fora do schema.
    """
    record = {"schema_version": 1, "tree": tree, "commit": commit, "images": dict(images)}
    validate(record_schema(), record)
    return record


def load_record(raw: bytes, tree: str) -> dict[str, Any]:
    """Raises:
    ReleaseError: JSON inválido ou registro de outra tree.
    ValidationError: registro fora do schema.
    """
    try:
        record = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ReleaseError("record=json") from error
    validate(record_schema(), record)
    if record["tree"] != tree:
        raise ReleaseError(f"record=tree expected={tree} got={record['tree']}")
    return record


def promotion_id(now: datetime, tree: str) -> str:
    return f"{now.astimezone(UTC):%Y%m%dT%H%M%SZ}-{tree[:12]}"


def promotion_release(record: dict[str, Any], identifier: str) -> dict[str, Any]:
    """Raises:
    ValidationError: promotion_id ou registro fora do schema.
    """
    release = {**record, "promotion_id": identifier}
    validate(release_schema(), release)
    return release


def next_prod_tag(tags: Iterable[str], today: date) -> str:
    day = today.isoformat()
    used = [
        int(found.group(2))
        for found in (_PROD_TAG.fullmatch(tag) for tag in tags)
        if found is not None and found.group(1) == day
    ]
    return f"prod/{day}.{max(used, default=0) + 1}"


def resolve_tree(value: str, rev_parse: Callable[[str], str]) -> str:
    """Returns:
    Tree do HEAD (valor vazio), da tag prod/* informada ou a própria tree.
    Raises:
    ReleaseError: valor fora desses formatos ou resolução sem tree válida.
    """
    if _TREE.fullmatch(value):
        return value
    if value == "":
        expression = "HEAD^{tree}"
    elif _PROD_TAG.fullmatch(value):
        expression = f"refs/tags/{value}^{{tree}}"
    else:
        raise ReleaseError(f"release_tree=invalid value={value}")
    tree = rev_parse(expression).strip()
    if not _TREE.fullmatch(tree):
        raise ReleaseError(f"release_tree=unresolved value={value}")
    return tree


def render_compose(template: str, image: str) -> str:
    """Raises:
    ReleaseError: imagem sem digest ou template sem exatamente um marcador.
    """
    if _REFERENCE.fullmatch(image) is None:
        raise ReleaseError(f"compose=image value={image}")
    if template.count(IMAGE_PLACEHOLDER) != 1:
        raise ReleaseError("compose=placeholder")
    return template.replace(IMAGE_PLACEHOLDER, image)


def dumps(document: dict[str, Any]) -> bytes:
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _git_rev_parse(expression: str) -> str:
    return subprocess.run(  # noqa: S603 -- fixed git binary, validated expression.
        ["git", "rev-parse", "--verify", expression],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def _field(record: dict[str, Any], name: str) -> str:
    value: Any = record
    for part in name.split("."):
        value = value.get(part) if isinstance(value, dict) else None
    if not isinstance(value, str):
        raise ReleaseError(f"field=unknown name={name}")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="release.json por tree e da promoção")
    commands = parser.add_subparsers(dest="command", required=True)
    record = commands.add_parser("record")
    names = ("tree", "commit", "out", "compose", "compose-out")
    for name in (*names, *(item.replace("_", "-") for item in IMAGE_NAMES)):
        record.add_argument(f"--{name}", required=True)
    promote = commands.add_parser("promote")
    for name in ("record", "tree", "promotion-id", "out"):
        promote.add_argument(f"--{name}", required=True)
    field = commands.add_parser("field")
    for name in ("record", "tree", "name"):
        field.add_argument(f"--{name}", required=True)
    commands.add_parser("promotion-id").add_argument("--tree", required=True)
    commands.add_parser("next-tag")
    commands.add_parser("resolve-tree").add_argument("--value", default="")
    return parser


def _run(arguments: argparse.Namespace) -> str | None:
    command = arguments.command
    if command == "record":
        images = {name: getattr(arguments, name) for name in IMAGE_NAMES}
        record = build_record(arguments.tree, arguments.commit, images)
        template = Path(arguments.compose).read_text(encoding="utf-8")
        compose = render_compose(template, record["images"]["central_api"])
        Path(arguments.out).write_bytes(dumps(record))
        Path(arguments.compose_out).write_text(compose, encoding="utf-8")
        return None
    if command in {"promote", "field"}:
        record = load_record(Path(arguments.record).read_bytes(), arguments.tree)
        if command == "field":
            return _field(record, arguments.name)
        release = promotion_release(record, arguments.promotion_id)
        Path(arguments.out).write_bytes(dumps(release))
        return None
    if command == "promotion-id":
        return promotion_id(datetime.now(UTC), arguments.tree)
    if command == "next-tag":
        names = [line.rsplit("refs/tags/", 1)[-1].strip() for line in sys.stdin]
        return next_prod_tag(names, datetime.now(UTC).date())
    return resolve_tree(arguments.value, _git_rev_parse)


def main(argv: list[str] | None = None) -> int:
    """Raises:
    ReleaseError, ValidationError: entrada fora do contrato; nada é gravado.
    """
    output = _run(_parser().parse_args(argv))
    if output is not None:
        sys.stdout.write(output + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
