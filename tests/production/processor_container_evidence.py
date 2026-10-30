"""Validação estática do registro selado e dos materiais de entrada R4."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tarfile
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from typing import IO

BASE = "python@sha256:9d2e5553305c7c7b0097999bb17187c69b921ccd6bc9d40e4bb5ebe652c00285"
IMAGE_PATTERN = re.compile(r"sha256:[0-9a-f]{64}")
SECTION_KEYS = {
    "source": "repository_root git_head git_tree copy_inventory before_inventory after_inventory "
    "status_record approved_diff",
    "context": "archive emitted_inventory verified_inventory exclusions dockerignore "
    "directory_metadata verified_directory_metadata",
    "recipe": "source execution diff from_replacements source_copy_path supplemental_ignore_absent",
    "base": "reference local_observation materials_validation",
    "build": "builder driver buildkit platform argv environment started_at finished_at "
    "duration_seconds process_group_id exit_code reference metadata iidfile log history "
    "provenance resources_before resources_after",
    "image": "id os architecture local_tag inspect",
    "ownership": "run_label phase_label revision_label",
}


def require(condition: object, reason: str) -> None:
    """Rejeita pré-condição inválida sem convertê-la em RED."""
    if not condition:
        raise RuntimeError(f"setup_error reason={reason}")


def digest(path: Path) -> str:
    """Calcula SHA256 sem carregar artefato inteiro na memória."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _json(path: Path) -> Any:
    require(path.stat().st_size <= 8 * 1024 * 1024, "json_size")
    return json.loads(path.read_text(encoding="utf-8"))


def _stream_hash(stream: IO[bytes]) -> str:
    result = hashlib.sha256()
    for chunk in iter(lambda: stream.read(65536), b""):
        result.update(chunk)
    return result.hexdigest()


def _relative(value: str) -> str:
    path = PurePosixPath(value)
    require(not path.is_absolute() and ".." not in path.parts, "artifact_path")
    require(bool(value) and "\\" not in value, "artifact_path")
    return str(path)


def _scope(path: str) -> None:
    allowed = path in {".dockerignore", "pyproject.toml"} or path.startswith(
        ("packages/", "apps/data_processor/")
    )
    excluded = {".git", ".superpowers", ".venv", "__pycache__", "node_modules", "data", "logs"}
    require(allowed and not excluded.intersection(PurePosixPath(path).parts), "copy_scope")
    require(not path.endswith((".env", ".md", ".pyc", ".pyo")), "excluded_input")


def _shape(record: dict[str, Any]) -> None:
    scalar = {"schema_version", "run_id", "phase", "status", "dependency_evidence"}
    require(set(record) == set(SECTION_KEYS) | scalar, "build_keys")
    for key, names in SECTION_KEYS.items():
        require(
            isinstance(record[key], dict) and set(record[key]) == set(names.split()),
            f"build_keys_{key}",
        )
    source, recipe = record["source"], record["recipe"]
    require(
        all(re.fullmatch(r"[0-9a-f]{40}", source[key]) for key in ("git_head", "git_tree")),
        "source_revision",
    )
    require(Path(source["repository_root"]).is_absolute(), "source_root")
    require(
        recipe["from_replacements"] == 2 and recipe["supplemental_ignore_absent"] is True,
        "recipe_metadata",
    )
    require(recipe["source_copy_path"] == "apps/data_processor/Dockerfile", "recipe_copy_path")
    labels = record["ownership"]
    require(
        labels
        == {
            "run_label": f"io.cnesdata.r4.run={record['run_id']}",
            "phase_label": f"io.cnesdata.r4.phase={record['phase']}",
            "revision_label": f"org.opencontainers.image.revision={source['git_head']}",
        },
        "ownership_labels",
    )
    require(record["build"]["buildkit"] == "v0.34.0", "buildkit")
    require(record["build"]["process_group_id"] > 0 and record["build"]["reference"], "build_owner")
    require(
        (record["image"]["os"], record["image"]["architecture"]) == ("linux", "amd64"),
        "image_platform",
    )


def _build_arguments(arguments: Any) -> None:
    require(
        isinstance(arguments, list) and all(isinstance(arg, str) for arg in arguments), "build_argv"
    )
    for flag in ("--load", "--pull=false", "--provenance=mode=max", "--network=default"):
        require(flag in arguments, "build_required_flag")
    for flag, expected in (
        ("--platform", "linux/amd64"),
        ("--builder", "default"),
        ("--build-arg", "OS_PATCH_LEVEL=base"),
    ):
        require(
            flag in arguments and arguments[arguments.index(flag) + 1] == expected,
            "build_argument_value",
        )
    forbidden = ("--push", "--secret", "--ssh", "--allow", "--no-cache", "--cache-to")
    require(not any(arg.split("=", 1)[0] in forbidden for arg in arguments), "build_forbidden_flag")


def _closure(value: Any, root: Path) -> None:
    if isinstance(value, list):
        for child in value:
            _closure(child, root)
        return
    if not isinstance(value, dict):
        return
    if "path" in value or "sha256" in value:
        require(set(value) == {"path", "sha256"}, "artifact_keys")
        path = (root / _relative(value["path"])).resolve()
        require(path.is_relative_to(root) and path.is_file(), "artifact_escape")
        require(digest(path) == value["sha256"], "artifact_hash")
        return
    for child in value.values():
        _closure(child, root)


def _rows(rows: Any, directory: bool = False) -> dict[str, Any]:
    require(isinstance(rows, list) and rows, "inventory_empty")
    expected = {"path", "fs_mode"} if directory else {"path", "fs_mode", "git_mode", "sha256"}
    result: dict[str, Any] = {}
    for row in rows:
        require(set(row) == expected, "inventory_keys")
        path = _relative(row["path"])
        require(path not in result and path == row["path"], "inventory_duplicate")
        require(re.fullmatch(r"[0-7]{4}", row["fs_mode"]), "physical_mode")
        if not directory:
            _scope(path)
            require(row["git_mode"] in {"100644", "100755", "120000"}, "git_mode")
            require(re.fullmatch(r"[0-9a-f]{64}", row["sha256"]), "file_hash")
        result[path] = row
    require(list(result) == sorted(result), "inventory_order")
    return result


def _tar_hash(archive: tarfile.TarFile, member: tarfile.TarInfo) -> str:
    if member.issym():
        _relative(os.path.normpath(str(PurePosixPath(member.name).parent / member.linkname)))
        return hashlib.sha256(member.linkname.encode()).hexdigest()
    stream = archive.extractfile(member)
    if stream is None:
        raise RuntimeError("setup_error reason=tar_stream")
    return _stream_hash(stream)


def _archive(path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    files: dict[str, Any] = {}
    directories: dict[str, Any] = {}
    size = 0
    with tarfile.open(path) as archive:
        for member in archive:
            name = _relative(member.name)
            size += member.size
            require(
                size <= 256 * 1024 * 1024 and len(files) + len(directories) < 10000, "context_size"
            )
            require(name not in files and name not in directories, "tar_duplicate")
            mode = f"{member.mode:04o}"
            if member.isdir():
                directories[name] = {"path": name, "fs_mode": mode}
                continue
            require(member.isfile() or member.issym(), "tar_type")
            content_hash = _tar_hash(archive, member)
            files[name] = {"fs_mode": mode, "sha256": content_hash}
    return files, directories


def _inputs(record: dict[str, Any], root: Path) -> None:
    def read(reference: dict[str, str]) -> Any:
        return _json(root / reference["path"])

    source, context, recipe = (record[key] for key in ("source", "context", "recipe"))
    files = _rows(read(source["copy_inventory"]))
    for reference in (
        source["before_inventory"],
        source["after_inventory"],
        context["emitted_inventory"],
        context["verified_inventory"],
    ):
        require(_rows(read(reference)) == files, "copy_inventory_drift")
    directories = _rows(read(context["directory_metadata"]), True)
    require("." in directories, "context_root_mode")
    parents = {str(parent) for name in files for parent in PurePosixPath(name).parents}
    require(set(directories) == parents, "context_directories")
    require(
        _rows(read(context["verified_directory_metadata"]), True) == directories,
        "directory_mode_drift",
    )
    archived, archived_dirs = _archive(root / context["archive"]["path"])
    require(
        archived == {key: {k: row[k] for k in ("fs_mode", "sha256")} for key, row in files.items()},
        "tar_files",
    )
    require(archived_dirs == directories, "tar_directories")
    original = (root / recipe["source"]["path"]).read_bytes()
    executed = (root / recipe["execution"]["path"]).read_bytes()
    require(original.count(b"FROM python:3.13-slim") == 2, "recipe_from_count")
    require(
        executed == original.replace(b"FROM python:3.13-slim", b"FROM " + BASE.encode()),
        "recipe_transformation",
    )
    require(
        files["apps/data_processor/Dockerfile"]["sha256"] == recipe["source"]["sha256"],
        "copied_dockerfile",
    )
    require(files[".dockerignore"]["sha256"] == context["dockerignore"]["sha256"], "ignore_hash")


def _materials(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [material for child in value for material in _materials(child)]
    if not isinstance(value, dict):
        return []
    direct = value.get("materials", [])
    nested = [
        material
        for key, child in value.items()
        if key != "materials"
        for material in _materials(child)
    ]
    return [*direct, *nested]


def evidence() -> tuple[dict[str, Any], str]:
    """Valida o registro e seu fechamento antes de qualquer recurso Docker."""
    image = os.environ["CNES_PROCESSOR_IMAGE_ID"]
    require(IMAGE_PATTERN.fullmatch(image), "immutable_image_id")
    path = Path(os.environ["CNES_PROCESSOR_IMAGE_EVIDENCE"]).resolve()
    expected = os.environ["CNES_PROCESSOR_BUILD_SHA256"]
    require(re.fullmatch(r"[0-9a-f]{64}", expected) and digest(path) == expected, "build_hash")
    record = _json(path)
    _shape(record)
    require(record["schema_version"] == "cnesdata.r4.build.v2", "build_version")
    require(record["status"] == "built" and record["image"]["id"] == image, "built_image")
    require(record["dependency_evidence"] == "pending_first_probe", "dependency_chronology")
    require(re.fullmatch(r"[0-9a-f]{32}", record["run_id"]), "run_id")
    require(record["phase"] in {"baseline", "green"}, "phase")
    build = record["build"]
    _build_arguments(build["argv"])
    require(build["exit_code"] == 0 and 0 <= build["duration_seconds"] <= 1200, "build_result")
    require(
        (build["builder"], build["driver"], build["platform"])
        == ("default", "docker", "linux/amd64"),
        "build_platform",
    )
    require(record["base"]["reference"] == BASE, "base_reference")
    _closure(record, path.parent)
    _inputs(record, path.parent)
    metadata = _json(path.parent / build["metadata"]["path"])
    require(metadata["buildx.build.ref"] == build["reference"], "build_reference")
    require(metadata["containerimage.config.digest"] == image, "config_digest")
    require((path.parent / build["iidfile"]["path"]).read_text().strip() == image, "iidfile")
    materials = _materials(_json(path.parent / build["provenance"]["path"]))
    require(
        any(
            "python" in item.get("uri", "")
            and item.get("digest", {}).get("sha256") == BASE.split("sha256:")[1]
            for item in materials
        ),
        "base_material",
    )
    return record, expected
