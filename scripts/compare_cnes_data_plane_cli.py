"""CLI do gate golden/shadow — driver de execução, relatório e códigos de saída.

Uso: python scripts/compare_cnes_data_plane_cli.py --fixtures docs/fixtures/data-plane \
    --output docs/baselines/cnes-local-shadow-report.json --mode {golden,shadow}
"""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any
from uuid import uuid4

if __package__ in (None, ""):  # `python scripts/compare_cnes_data_plane_cli.py` direto
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cnes_infra import config
from cnes_infra.object_store.filesystem import FilesystemObjectStore
from scripts.compare_cnes_data_plane import (
    APPROVED_RULES,
    ComparisonDifference,
    UnexplainedDifference,
    _read_manifest,
    _write_json,
    compare_outputs,
    materialize_actual_directory,
    materialize_expected_directory,
    require_explained,
    run_vertical_slice,
)

if TYPE_CHECKING:
    from cnes_domain.ports.object_store import ObjectStorePort

LOGGER = logging.getLogger(__name__)


def _local_s3_client(endpoint_url: str | None) -> Any:
    import boto3
    from botocore.config import Config

    access_key = os.environ.get("AWS_ACCESS_KEY_ID") if endpoint_url else None
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY") if endpoint_url else None
    # A local endpoint must never fall back to ~/.aws/credentials or IMDS: that would sign
    # requests against LocalStack with someone's real AWS key. Real S3 keeps the default
    # provider chain and virtual-hosted addressing (path style gets 307 outside us-east-1).
    if endpoint_url and not (access_key and secret_key):
        raise ValueError("s3_endpoint_url=set aws_credentials=missing")
    style = "path" if endpoint_url else "virtual"
    return boto3.client(  # pyright: ignore[reportUnknownMemberType]
        "s3", region_name="us-east-1", endpoint_url=endpoint_url,
        aws_access_key_id=access_key, aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4", s3={"addressing_style": style}),
    )


def _shadow_store(run_id: str) -> ObjectStorePort:
    from botocore.exceptions import ClientError

    from cnes_infra.object_store.s3 import S3ObjectStore

    # This gate always runs against a local LocalStack (never real AWS), so the region is
    # fixed instead of inheriting config.S3_REGION (sa-east-1, the production default).
    client = _local_s3_client(config.S3_ENDPOINT_URL or None)
    try:
        client.create_bucket(Bucket=config.S3_BUCKET)
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code", "")
        if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
            raise
    return S3ObjectStore(client, config.S3_BUCKET, prefix=f"compare-cnes-data-plane/{run_id}")


def _build_store(mode: str, tmp_dir: Path, run_id: str) -> ObjectStorePort:
    if mode == "golden":
        return FilesystemObjectStore(tmp_dir / "store")
    return _shadow_store(run_id)


def _current_commit_sha() -> str:
    git = shutil.which("git")
    if git is None:
        return "unknown"
    args = (git, "rev-parse", "HEAD")
    completed = subprocess.run(args, capture_output=True, text=True, check=False)
    return completed.stdout.strip() or "unknown"


def _build_report(
    fixtures: Path, mode: str, differences: tuple[ComparisonDifference, ...]
) -> dict[str, Any]:
    manifest = _read_manifest(fixtures)
    layers = sorted({difference.layer for difference in differences})
    return {
        "mode": mode,
        "commit_sha": _current_commit_sha(),
        "recorded_at": datetime.now(UTC).isoformat(),
        "fixture_sha256": {n: m["sha256"] for n, m in manifest.get("files", {}).items()},
        "difference_count": len(differences),
        "differences_by_layer": {
            layer: sum(1 for d in differences if d.layer == layer) for layer in layers
        },
        "approved_rules_used": sorted({d.rule for d in differences if d.rule}),
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixtures", type=Path, default=Path("docs/fixtures/data-plane"))
    default_output = Path("docs/baselines/cnes-local-shadow-report.json")
    parser.add_argument("--output", type=Path, default=default_output)
    parser.add_argument("--mode", choices=("golden", "shadow"), default="golden")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Roda o vertical slice sobre a fixture e falha caso haja diferença não aprovada."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = _parse_args(argv)
    with TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        run_id = f"compare-{args.mode}-{uuid4().hex[:8]}"
        store = _build_store(args.mode, tmp_dir, run_id)
        artifacts = run_vertical_slice(args.fixtures, store, run_id)
        expected_dir, actual_dir = tmp_dir / "expected", tmp_dir / "actual"
        materialize_expected_directory(args.fixtures, expected_dir)
        materialize_actual_directory(store, artifacts, actual_dir)
        differences = compare_outputs(expected_dir, actual_dir)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        _write_json(args.output, _build_report(args.fixtures, args.mode, differences))
        try:
            require_explained(differences, APPROVED_RULES)
        except UnexplainedDifference as error:
            LOGGER.error("compare_cnes status=unexplained mode=%s error=%s", args.mode, error)
            return 1
    LOGGER.info("compare_cnes status=ok mode=%s differences=%d", args.mode, len(differences))
    return 0


if __name__ == "__main__":
    sys.exit(main())
