"""Bundle de promoção: release.json, compose da API e config.json, nada além."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

from deploy.release import dumps, load_record, promotion_release, render_compose


class BundleError(ValueError):
    pass


def render_config(output: bytes) -> bytes:
    """Returns:
    config.json canônico (chaves ordenadas, compacto, sem newline) da saída do tofu.
    Raises:
    BundleError: saída que não é objeto de strings aceito por carregar_config_json.
    """
    try:
        value = json.loads(output.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise BundleError("config=json") from error
    if not isinstance(value, dict) or not value:
        raise BundleError("config=not_object")
    raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    from cnes_infra.config import carregar_config_json

    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory, "config.json")
        path.write_bytes(raw)
        try:
            carregar_config_json(path, {})
        except OSError as error:
            raise BundleError(f"config=contract reason={error}") from error
    return raw


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Monta o bundle de promoção")
    for name in ("record", "tree", "promotion-id", "compose", "config-output", "out"):
        parser.add_argument(f"--{name}", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    """Raises:
    BundleError, ReleaseError, ValidationError: insumo fora do contrato; nada é gravado.
    """
    arguments = _parser().parse_args(argv)
    record = load_record(Path(arguments.record).read_bytes(), arguments.tree)
    files = {
        "release.json": dumps(promotion_release(record, arguments.promotion_id)),
        "compose.yaml": render_compose(
            Path(arguments.compose).read_text(encoding="utf-8"), record["images"]["central_api"]
        ).encode("utf-8"),
        "config.json": render_config(Path(arguments.config_output).read_bytes()),
    }
    out = Path(arguments.out)
    staging = Path(tempfile.mkdtemp(prefix=".bundle-", dir=out.parent))
    try:
        for name, body in files.items():
            (staging / name).write_bytes(body)
        staging.rename(out)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
