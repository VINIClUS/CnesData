"""Contrato comportamental da imagem imutável do processor e seus volumes."""

from __future__ import annotations

import errno
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

import pytest
from processor_container_support import PATHS, Gate

pytestmark = pytest.mark.integration
PROBE_KEYS = {
    "/tmp": "temporary_explicit",  # noqa: S108
    "/logs": "logging",
    "/data": "data",
}

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(scope="module")
def gate() -> Iterator[Gate]:
    instance = Gate()
    try:
        yield instance
    finally:
        instance.close()


def _mounts(observed: dict[str, Any]) -> dict[str, str]:
    return {mount["Destination"]: mount["Name"] for mount in observed["container"]["Mounts"]}


def _root_valid(observed: dict[str, Any]) -> bool:
    root = observed["result"]["root"]
    denied = all(
        not result["ok"] and result["errno"] in {errno.EACCES, errno.EROFS}
        for result in root["outside"]
    )
    return (
        observed["container"]["HostConfig"]["ReadonlyRootfs"] is True
        and "ro" in root["mount_options"]
        and "rw" not in root["mount_options"]
        and root["statvfs_readonly"] is True
        and denied
    )


def _security(observed: dict[str, Any], instance: Gate) -> bool:
    container = observed["container"]
    host = container["HostConfig"]
    return (
        container["Image"] == instance.image_id
        and container["Config"]["Image"] == instance.image_id
        and container["Config"]["User"] == "app"
        and host["NetworkMode"] == "none"
        and not host["PortBindings"]
        and not host["Privileged"]
        and host["CapDrop"] == ["ALL"]
        and host["SecurityOpt"] == ["no-new-privileges"]
        and host["PidsLimit"] == 64
        and host["NanoCpus"] == 1_000_000_000
        and host["Memory"] == host["MemorySwap"] == 512 * 1024 * 1024
        and not host["Binds"]
        and not host["Tmpfs"]
    )


def _temporary_valid(value: dict[str, Any]) -> bool:
    return value["ok"] and all(
        (
            value["directory"] == "/tmp",  # noqa: S108
            value["fd_path"].startswith("/tmp/"),  # noqa: S108
            value["roundtrip"],
            value["unlinked"],
            value["closed"],
        )
    )


def _logging_valid(value: dict[str, Any], identity: dict[str, Any]) -> bool:
    return value["ok"] and all(
        (
            value["returncode"] == 1,
            value["profile_rejected"],
            value["marker"],
            value["file_uid"] == identity["app_uid"],
            value["handlers"]
            == [{"path": "/logs/cnes_exporter.log", "max_bytes": 10485760, "backups": 5}],
        )
    )


def _path_valid(path: str, result: dict[str, Any]) -> bool:
    if path == "/tmp":  # noqa: S108
        return _temporary_valid(result["temporary"]) and _temporary_valid(
            result["temporary_explicit"]
        )
    if path == "/logs":
        return result["log_file"] == "/logs/cnes_exporter.log" and _logging_valid(
            result["logging"], result["identity"]
        )
    data = result["data"]
    return data["ok"] and all(
        (data["roundtrip"], data["removed"], data["sentinel"] == result["token"])
    )


def _mode_valid(path: str, result: dict[str, Any]) -> bool:
    metadata = result["paths"][path]
    if path == "/tmp":  # noqa: S108
        return metadata == {"uid": 0, "gid": 0, "mode": "1777"}
    identity = result["identity"]
    return (metadata["uid"], metadata["gid"]) == (identity["app_uid"], identity["app_gid"])


def _violations(observed: dict[str, Any], instance: Gate) -> set[str]:
    result = observed["result"]
    identity = result["identity"]
    failures = set()
    if not all(
        (
            identity["uid"] == identity["app_uid"] > 0,
            identity["gid"] == identity["app_gid"],
            identity["name"] == "app",
        )
    ):
        failures.add("identity")
    if not _security(observed, instance):
        failures.add("security")
    if not _root_valid(observed):
        failures.add("root")
    mounts = {mount["Destination"]: mount for mount in observed["container"]["Mounts"]}
    if set(mounts) != set(PATHS):
        failures.add("mount_inventory")
    for path in PATHS:
        mount = mounts.get(path, {})
        source = PurePosixPath(mount.get("Source", ""))
        if not (
            mount.get("Type") == "volume"
            and mount.get("RW") is True
            and mount.get("Name") in instance.state["volumes"]
            and source.parts[-2:] == (mount.get("Name"), "_data")
        ):
            failures.add(f"mount:{path}")
        if not _path_valid(path, result):
            failures.add(f"path:{path}")
        if not _mode_valid(path, result):
            failures.add(f"mode:{path}")
    return failures


def _persistent(observed: dict[str, Any], instance: Gate) -> None:
    assert observed["result"]["data"]["previous"] == instance.token
    assert observed["result"]["logging"]["previous"] is True


@pytest.fixture(scope="module")
def named_witness(gate: Gate) -> dict[str, str]:
    names = {path: gate.volume() for path in PATHS}
    with gate.container(names) as original:
        first = gate.probe_result(original)
        assert not _violations(first, gate)
        assert _mounts(first) == names
        restarted = gate.probe_result(original)
        assert not _violations(restarted, gate)
        _persistent(restarted, gate)
    with gate.container(names) as recreated:
        final = gate.probe_result(recreated)
        assert not _violations(final, gate)
        assert _mounts(final) == names
        _persistent(final, gate)
    return names


def test_metadados_da_imagem_preservam_contrato(gate: Gate) -> None:
    configuration = gate.image["Config"]
    assert configuration["User"] == "app"
    assert configuration["Entrypoint"] == ["python", "-m", "data_processor.main"]
    assert set(configuration["Volumes"] or {}) == set(PATHS)
    labels = configuration["Labels"]
    assert labels["io.cnesdata.r4.run"] == gate.token
    assert labels["io.cnesdata.r4.phase"] == gate.phase
    assert labels["org.opencontainers.image.revision"] == gate.record["source"]["git_head"]


def test_copia_anonima_preserva_arquivos_apos_restart_e_recriacao(gate: Gate) -> None:
    with gate.container() as original:
        first = gate.probe_result(original)
        assert not _violations(first, gate)
        names = _mounts(first)
        restarted = gate.probe_result(original)
        assert not _violations(restarted, gate)
        _persistent(restarted, gate)
    with gate.container(names) as recreated:
        final = gate.probe_result(recreated)
        assert not _violations(final, gate)
        assert _mounts(final) == names
        _persistent(final, gate)


def test_copia_nomeada_preserva_arquivos_apos_restart_e_recriacao(
    named_witness: dict[str, str],
) -> None:
    assert set(named_witness) == set(PATHS)
    assert len(set(named_witness.values())) == 3


@pytest.mark.parametrize("path", PATHS)
def test_rejeita_volume_somente_leitura(
    gate: Gate,
    named_witness: dict[str, str],
    path: str,
) -> None:
    with gate.container({path: f"{named_witness[path]},readonly"}) as row:
        observed = gate.probe_result(row)
        assert _mounts(observed)[path] == named_witness[path]
        assert _violations(observed, gate) == {f"mount:{path}", f"path:{path}"}
        key = PROBE_KEYS[path]
        assert observed["result"][key] == {
            "ok": False,
            "errno": errno.EROFS,
            "error": "OSError",
        }


@pytest.mark.parametrize("path", PATHS)
def test_rejeita_volume_sem_permissao_do_app(gate: Gate, path: str) -> None:
    name = gate.volume()
    with gate.container({path: f"{name},volume-nocopy"}) as row:
        observed = gate.probe_result(row)
        assert _mounts(observed)[path] == name
        assert observed["result"]["paths"][path] == {"uid": 0, "gid": 0, "mode": "0755"}
        assert _violations(observed, gate) == {f"mode:{path}", f"path:{path}"}
        key = PROBE_KEYS[path]
        assert observed["result"][key] == {
            "ok": False,
            "errno": errno.EACCES,
            "error": "PermissionError",
        }


def test_rejeita_raiz_gravavel(gate: Gate) -> None:
    with gate.container(writable=True) as row:
        observed = gate.probe_result(row)
        assert observed["container"]["HostConfig"]["ReadonlyRootfs"] is False
        assert "rw" in observed["result"]["root"]["mount_options"]
        assert observed["result"]["root"]["statvfs_readonly"] is False
        assert _violations(observed, gate) == {"root"}
