"""Entradas sintéticas exclusivas de unidade; nenhum build ou imagem foi executado."""

from __future__ import annotations

import hashlib
import json
import tarfile
from difflib import unified_diff
from io import BytesIO
from typing import TYPE_CHECKING, Any

from processor_container_evidence import BASE

if TYPE_CHECKING:
    from pathlib import Path

type Reference = dict[str, str]
type Inputs = dict[str, Reference]

UNIT_MARKER = "UNIT_FIXTURE_ONLY\nNO_BUILD_EXECUTED\nNO_IMAGE_EXISTS\nNOT_BUILD_OR_R4_EVIDENCE\n"
UNIT_IMAGE = "sha256:" + hashlib.sha256((UNIT_MARKER + "image").encode()).hexdigest()
UNIT_RUN = hashlib.sha256((UNIT_MARKER + "run").encode()).hexdigest()[:32]
UNIT_HEAD = hashlib.sha256((UNIT_MARKER + "source").encode()).hexdigest()[:40]
UNIT_TREE = hashlib.sha256((UNIT_MARKER + "tree").encode()).hexdigest()[:40]
UNIT_REFERENCE = "UNIT_FIXTURE_ONLY_NO_BUILD_EXECUTED"
RECIPE = b"FROM python:3.13-slim\nFROM python:3.13-slim\n"
PAYLOADS = {
    ".dockerignore": b"",
    "pyproject.toml": b'[project]\nname = "unit-fixture-only"\nversion = "0.0.0"\n',
    "apps/data_processor/Dockerfile": RECIPE,
}
DIRECTORIES = (".", "apps", "apps/data_processor")


def _reference(root: Path, name: str) -> Reference:
    return {"path": name, "sha256": hashlib.sha256((root / name).read_bytes()).hexdigest()}


def _write(root: Path, name: str, payload: bytes) -> Reference:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    path.chmod(0o644)
    return _reference(root, name)


def _json(root: Path, name: str, value: object) -> Reference:
    return _write(root, name, (json.dumps(value, indent=2, sort_keys=True) + "\n").encode())


def _archive(root: Path, inventory: list[dict[str, str]]) -> Reference:
    output = BytesIO()
    context = root / "context"
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name in DIRECTORIES:
            member = tarfile.TarInfo(name)
            member.type = tarfile.DIRTYPE
            member.mode = (context / name).stat().st_mode & 0o777
            archive.addfile(member)
        for row in inventory:
            payload = (context / row["path"]).read_bytes()
            member = tarfile.TarInfo(row["path"])
            member.mode = int(row["fs_mode"], 8)
            member.size = len(payload)
            archive.addfile(member, BytesIO(payload))
    return _write(root, "context.tar", output.getvalue())


def _inputs(root: Path) -> Inputs:
    context = root / "context"
    for name in DIRECTORIES:
        directory = context / name
        directory.mkdir(parents=True, exist_ok=True)
        directory.chmod(0o755)
    inventory = []
    for name, payload in sorted(PAYLOADS.items()):
        reference = _write(root, f"context/{name}", payload)
        inventory.append(
            {"path": name, "fs_mode": "0644", "git_mode": "100644", "sha256": reference["sha256"]}
        )
    directories = [{"path": name, "fs_mode": "0755"} for name in DIRECTORIES]
    executed = RECIPE.replace(b"FROM python:3.13-slim", b"FROM " + BASE.encode())
    difference = "".join(
        unified_diff(
            RECIPE.decode().splitlines(keepends=True),
            executed.decode().splitlines(keepends=True),
            fromfile="unit-source/Dockerfile",
            tofile="unit-execution/Dockerfile",
        )
    )
    return {
        "archive": _archive(root, inventory),
        "files": _json(root, "file-inventory.json", inventory),
        "directories": _json(root, "directory-inventory.json", directories),
        "dockerignore": _reference(root, "context/.dockerignore"),
        "source_recipe": _reference(root, "context/apps/data_processor/Dockerfile"),
        "execution_recipe": _write(root, "unit-execution.Dockerfile", executed),
        "recipe_diff": _write(root, "unit-recipe.diff", difference.encode()),
    }


def _source(root: Path, inputs: Inputs) -> dict[str, Any]:
    return {
        "repository_root": str((root / "context").resolve()),
        "git_head": UNIT_HEAD,
        "git_tree": UNIT_TREE,
        "copy_inventory": inputs["files"],
        "before_inventory": inputs["files"],
        "after_inventory": inputs["files"],
        "status_record": _reference(root, "UNIT_FIXTURE_ONLY.txt"),
        "approved_diff": _write(root, "unit-source.diff", b""),
    }


def _context(inputs: Inputs) -> dict[str, Any]:
    return {
        "archive": inputs["archive"],
        "emitted_inventory": inputs["files"],
        "verified_inventory": inputs["files"],
        "exclusions": ["UNIT_FIXTURE_ONLY_NO_BUILD_EXECUTED"],
        "dockerignore": inputs["dockerignore"],
        "directory_metadata": inputs["directories"],
        "verified_directory_metadata": inputs["directories"],
    }


def _recipe(inputs: Inputs) -> dict[str, Any]:
    return {
        "source": inputs["source_recipe"],
        "execution": inputs["execution_recipe"],
        "diff": inputs["recipe_diff"],
        "from_replacements": 2,
        "source_copy_path": "apps/data_processor/Dockerfile",
        "supplemental_ignore_absent": True,
    }


def _build(root: Path) -> dict[str, Any]:
    marker = _reference(root, "UNIT_FIXTURE_ONLY.txt")
    metadata = {"buildx.build.ref": UNIT_REFERENCE, "containerimage.config.digest": UNIT_IMAGE}
    metadata["unit_fixture"] = UNIT_MARKER
    provenance = {
        "unit_fixture": UNIT_MARKER,
        "materials": [
            {"uri": "pkg:docker/python?unit-fixture=1", "digest": {"sha256": BASE.split(":", 1)[1]}}
        ],
    }
    return {
        "builder": "default",
        "driver": "docker",
        "buildkit": "v0.34.0",
        "platform": "linux/amd64",
        "argv": [
            "UNIT_FIXTURE_ONLY_NEVER_EXECUTE",
            "--load",
            "--pull=false",
            "--provenance=mode=max",
            "--network=default",
            "--platform",
            "linux/amd64",
            "--builder",
            "default",
            "--build-arg",
            "OS_PATCH_LEVEL=base",
        ],
        "environment": {"UNIT_FIXTURE_ONLY": "NO_BUILD_EXECUTED"},
        "started_at": "1970-01-01T00:00:00Z",
        "finished_at": "1970-01-01T00:00:00Z",
        "duration_seconds": 0,
        "process_group_id": 1,
        "exit_code": 0,
        "reference": UNIT_REFERENCE,
        "metadata": _json(root, "unit-metadata.json", metadata),
        "iidfile": _write(root, "unit.iid", (UNIT_IMAGE + "\n").encode()),
        "log": marker,
        "history": marker,
        "provenance": _json(root, "unit-provenance.json", provenance),
        "resources_before": marker,
        "resources_after": marker,
    }


def _record(root: Path, inputs: Inputs) -> dict[str, Any]:
    marker = _reference(root, "UNIT_FIXTURE_ONLY.txt")
    image = {"Id": UNIT_IMAGE, "Os": "linux", "Architecture": "amd64", "unit_fixture": UNIT_MARKER}
    return {
        "schema_version": "cnesdata.r4.build.v2",
        "run_id": UNIT_RUN,
        "phase": "green",
        "status": "built",
        "dependency_evidence": "pending_first_probe",
        "source": _source(root, inputs),
        "context": _context(inputs),
        "recipe": _recipe(inputs),
        "base": {"reference": BASE, "local_observation": marker, "materials_validation": marker},
        "build": _build(root),
        "image": {
            "id": UNIT_IMAGE,
            "os": "linux",
            "architecture": "amd64",
            "local_tag": "unit-fixture-only:never-built",
            "inspect": _json(root, "unit-image.json", image),
        },
        "ownership": {
            "run_label": f"io.cnesdata.r4.run={UNIT_RUN}",
            "phase_label": "io.cnesdata.r4.phase=green",
            "revision_label": f"org.opencontainers.image.revision={UNIT_HEAD}",
        },
    }


def unit_evidence(root: Path) -> dict[str, str]:
    """Args: root: diretório exclusivo da unidade.
    Returns: ambiente sintético para o construtor público.
    Raises: OSError em falha de arquivo.
    """
    root.mkdir()
    _write(root, "UNIT_FIXTURE_ONLY.txt", UNIT_MARKER.encode())
    reference = _json(root, "unit-record.json", _record(root, _inputs(root)))
    return {
        "CNES_PROCESSOR_IMAGE_ID": UNIT_IMAGE,
        "CNES_PROCESSOR_IMAGE_EVIDENCE": str(root / reference["path"]),
        "CNES_PROCESSOR_BUILD_SHA256": reference["sha256"],
        "CNES_PROCESSOR_RUN_DIR": str(root.parent / "gate-run"),
    }
