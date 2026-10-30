"""Fronteira Docker, evidências de execução e recursos exclusivos do gate R4."""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from processor_container_evidence import digest, evidence, require

if TYPE_CHECKING:
    from collections.abc import Callable

PATHS = ("/tmp", "/logs", "/data")  # noqa: S108
IMAGE_FORMAT = (
    '{"Id":{{json .Id}},"Os":{{json .Os}},"Architecture":{{json .Architecture}},'
    '"Config":{"User":{{json .Config.User}},"Entrypoint":{{json .Config.Entrypoint}},'
    '"Volumes":{{json .Config.Volumes}},"Labels":{{json .Config.Labels}}}}'
)
FIXED_FLAGS = [
    "--pull=never",
    "--platform",
    "linux/amd64",
    "--network",
    "none",
    "--user",
    "app",
    "--cap-drop",
    "ALL",
    "--security-opt",
    "no-new-privileges",
    "--pids-limit",
    "64",
    "--cpus",
    "1",
    "--memory",
    "512m",
    "--memory-swap",
    "512m",
    "--workdir",
    "/",
    "--entrypoint",
    "python",
]
ENVIRONMENT = {
    "PROFILE": "legacy",
    "DB_URL": "postgresql+psycopg://offline:offline@127.0.0.1:1/offline",
    "TMPDIR": "/tmp",  # noqa: S108
    "DATA_DIR": "/data",
    "BILLING_MODE": "disabled",
    "PYTHONDONTWRITEBYTECODE": "1",
}


class DockerTransport:
    """Executa a fronteira subprocess e mantém journal independente do bootstrap."""

    def __init__(
        self, config: Path, journal: Path, recorder: Callable[[dict[str, Any]], None] | None = None
    ) -> None:
        self.config, self.journal, self.recorder = config, journal, recorder

    def _publish(self, row: dict[str, Any], event: str) -> None:
        with self.journal.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"event": event, **row}) + "\n")
        if self.recorder is not None:
            self.recorder(row)

    def _execute(self, arguments: list[str], timeout: float) -> dict[str, Any]:
        row: dict[str, Any] = {
            "argv": [
                "/usr/bin/docker",
                "--config",
                str(self.config),
                "--context",
                "default",
                *arguments,
            ]
        }
        self._publish(row, "started")
        try:
            result = subprocess.run(  # noqa: S603
                row["argv"],
                check=False,
                capture_output=True,
                text=True,
                timeout=timeout,
                env={"PATH": "/usr/bin:/bin"},
            )
            row.update(code=result.returncode, stdout=result.stdout, stderr=result.stderr)
        except (subprocess.TimeoutExpired, OSError) as error:
            row["error"] = repr(error)
            raise RuntimeError("setup_error reason=docker_command") from error
        finally:
            self._publish(row, "finished")
        return row

    def command(self, arguments: list[str], timeout: float, cleanup: bool = False) -> str:
        """Executa comando comum somente com saída bem-sucedida."""
        row = self._execute(arguments, timeout)
        require(row["code"] == 0, f"docker_exit_{row['code']}")
        return row["stdout"]

    def inspect(self, name: str, kind: str, timeout: float) -> dict[str, Any]:
        """Lê objeto único ou ausência tipificada do recurso exato."""
        require(kind in {"container", "volume"}, "docker_inspect_kind")
        row = self._execute([kind, "inspect", name], timeout)
        if row["code"] != 0:
            diagnostics = {
                f"Error: No such {kind}: {name}",
                f"Error response from daemon: No such {kind}: {name}",
            }
            if kind == "volume":
                diagnostics.add(f"Error response from daemon: get {name}: no such volume")
            require(
                row["code"] == 1
                and row["stdout"].strip() in {"", "[]"}
                and row["stderr"].strip() in diagnostics,
                f"docker_exit_{row['code']}",
            )
            return {}
        try:
            observed = json.loads(row["stdout"])
        except json.JSONDecodeError as error:
            raise RuntimeError("setup_error reason=docker_inspect_json") from error
        require(
            isinstance(observed, list)
            and len(observed) == 1
            and isinstance(observed[0], dict)
            and observed[0],
            "docker_inspect_object",
        )
        return observed[0]


class Gate:
    """Possui recursos e evidências de uma execução serial explicitamente liberada."""

    def __init__(self) -> None:
        self.record, self.build_hash = evidence()
        self.image_id = self.record["image"]["id"]
        self.token = self.record["run_id"]
        self.phase = self.record["phase"]
        self.output = Path(os.environ["CNES_PROCESSOR_RUN_DIR"]).resolve()
        require(not self.output.exists() or not any(self.output.iterdir()), "fresh_output")
        self.output.mkdir(parents=True, exist_ok=True)
        self.config = self.output / "docker-config"
        self.config.mkdir()
        (self.config / "config.json").write_text("{}\n")
        self.limit = time.monotonic() + 900
        self.state: dict[str, Any] = {"containers": [], "volumes": {}, "commands": []}
        self.transport = DockerTransport(
            self.config, self.output / "docker-commands.jsonl", self._record_command
        )
        self.failed = False
        self.active_deadline: float | None = None
        self.first: dict[str, Any] | None = None
        self.probe = b""
        try:
            self.probe = Path(__file__).with_name("processor_container_probe.py").read_bytes()
            require(len(self.probe) <= 65536 and b"\0" not in self.probe, "probe_text")
            self.script = self.probe.decode("utf-8")
            self.save()
            self._connect()
        except BaseException:
            self._remove_config()
            self.state["setup_failed"] = True
            self.save()
            raise

    def _connect(self) -> None:
        endpoint = json.loads(
            self.command(
                ["context", "inspect", "default", "--format", "{{json .Endpoints.docker.Host}}"]
            )
        )
        require(endpoint == "unix:///var/run/docker.sock", "local_daemon_endpoint")
        self.image = json.loads(
            self.command(["image", "inspect", "--format", IMAGE_FORMAT, self.image_id])
        )
        require(self.image["Id"] == self.image_id, "local_image_identity")
        require(
            (self.image["Os"], self.image["Architecture"]) == ("linux", "amd64"), "local_platform"
        )
        self.handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
        for sig in self.handlers:
            signal.signal(sig, self.cancel)

    def cancel(self, signum: int, frame: Any) -> None:
        """Interrompe o corpo para permitir finally e recuperação do ledger."""
        raise KeyboardInterrupt(f"gate_cancelled signal={signum}")

    def save(self) -> None:
        """Persiste atribuição antes de cada mutação e diagnóstico depois dela."""
        self.state.update(
            run_id=self.token,
            phase=self.phase,
            image_id=self.image_id,
            build_json_sha256=self.build_hash,
            probe_sha256=hashlib.sha256(self.probe).hexdigest(),
            docker_config={
                "path": str(self.config),
                "owner": self.token,
                "contents_sha256": hashlib.sha256(b"{}\n").hexdigest(),
            },
        )
        temporary = self.output / "ledger.next"
        temporary.write_text(json.dumps(self.state, indent=2) + "\n")
        temporary.replace(self.output / "ledger.json")

    def command(
        self, arguments: list[str], deadline: float | None = None, cleanup: bool = False
    ) -> str:
        """Executa só a fronteira Docker limitada e registra resultado bruto."""
        remaining = (
            min(self.limit, deadline or self.active_deadline or self.limit) - time.monotonic()
        )
        require(cleanup or remaining > 0, "gate_deadline")
        try:
            return self.transport.command(arguments, 5 if cleanup else min(30, remaining), cleanup)
        except RuntimeError:
            self.failed = True
            raise

    def _record_command(self, row: dict[str, Any]) -> None:
        if not self.state["commands"] or self.state["commands"][-1] is not row:
            self.state["commands"].append(row)
        self.save()

    def inspect(self, name: str, kind: str = "container", cleanup: bool = False) -> dict[str, Any]:
        """Lê somente o recurso exato, sem seleção por recência."""
        remaining = min(self.limit, self.active_deadline or self.limit) - time.monotonic()
        require(cleanup or remaining > 0, "gate_deadline")
        try:
            observed = self.transport.inspect(name, kind, 5 if cleanup else min(30, remaining))
            require(cleanup or observed, "docker_exit_1")
            return observed
        except RuntimeError:
            self.failed = True
            raise

    def volume(self) -> str:
        """Cria volume nomeado com registro prévio e rótulos exclusivos."""
        require(not self.failed and time.monotonic() < self.limit, "gate_failed")
        name = f"cnes-r4-{self.token}-{self.phase}-v{len(self.state['volumes'])}"
        self.state["volumes"][name] = {"kind": "named"}
        self.save()
        self.command(
            [
                "volume",
                "create",
                "--label",
                f"io.cnesdata.r4.run={self.token}",
                "--label",
                f"io.cnesdata.r4.phase={self.phase}",
                name,
            ]
        )
        observed = self.inspect(name, "volume")
        require(
            observed["Labels"].get("io.cnesdata.r4.run") == self.token
            and observed["Labels"].get("io.cnesdata.r4.phase") == self.phase,
            "new_volume_owner",
        )
        self.state["volumes"][name]["created"] = observed["CreatedAt"]
        self.save()
        return name

    def _adopt(self, row: dict[str, Any], cleanup: bool = False) -> dict[str, Any]:
        observed = self.inspect(row["name"], cleanup=cleanup)
        if not observed and cleanup:
            return {}
        labels = observed["Config"]["Labels"]
        require(
            labels.get("io.cnesdata.r4.run") == self.token
            and labels.get("io.cnesdata.r4.phase") == self.phase,
            "container_ownership",
        )
        require(not row.get("id") or row["id"] == observed["Id"], "container_replaced")
        previous = row.get("inspect", {}).get("Mounts")
        require(previous is None or previous == observed["Mounts"], "mount_replaced")
        row["id"] = observed["Id"]
        row["inspect"] = observed
        for mount in observed["Mounts"]:
            require(mount["Type"] == "volume", "mount_type")
            name = mount["Name"]
            if name not in self.state["volumes"]:
                require(re.fullmatch(r"[0-9a-f]{64}", name), "anonymous_name")
                self.state["volumes"][name] = {"kind": "anonymous", "parent": row["id"]}
            if "created" not in self.state["volumes"][name]:
                creation = self.inspect(name, "volume", cleanup)["CreatedAt"]
                self.state["volumes"][name]["created"] = creation
        self.save()
        return observed

    @contextmanager
    def container(self, mounts: dict[str, str] | None = None, writable: bool = False):
        """Atribui filhos antes do probe e remove o pai mesmo em falha."""
        require(
            not self.failed
            and len(self.state["containers"]) < 20
            and time.monotonic() < self.limit,
            "container_budget",
        )
        for path, specification in (mounts or {}).items():
            source, *options = specification.split(",")
            require(path in PATHS and source in self.state["volumes"], "owned_mount_source")
            require(set(options) <= {"readonly", "volume-nocopy"}, "mount_options")
        row: dict[str, Any] = {
            "name": f"cnes-r4-{self.token}-{self.phase}-c{len(self.state['containers'])}",
            "deadline": time.monotonic() + 20,
        }
        row["cidfile"] = str(self.output / f"{row['name']}.cid")
        self.active_deadline = row["deadline"]
        self.state["containers"].append(row)
        self.save()
        args = [
            "create",
            "--name",
            row["name"],
            "--cidfile",
            row["cidfile"],
            *FIXED_FLAGS,
            "--label",
            f"io.cnesdata.r4.run={self.token}",
            "--label",
            f"io.cnesdata.r4.phase={self.phase}",
        ]
        if not writable:
            args.append("--read-only")
        environment = {**ENVIRONMENT, "CNES_R4_RUN_TOKEN": self.token}
        for key, value in environment.items():
            args.extend(["--env", f"{key}={value}"])
        for path, source in (mounts or {}).items():
            args.extend(["--mount", f"type=volume,source={source},target={path}"])
        try:
            self.command([*args, self.image_id, "-I", "-B", "-c", self.script], row["deadline"])
            self._adopt(row)
            yield row
        finally:
            try:
                self.remove(row)
            finally:
                self.active_deadline = None

    def probe_result(self, row: dict[str, Any]) -> dict[str, Any]:
        """Inicia ou reinicia o mesmo ID sem renovar seu deadline."""
        self.command(["start", row["id"]], row["deadline"])
        code = self.command(["wait", row["id"]], row["deadline"]).strip()
        output = self.command(["logs", row["id"]], row["deadline"])
        self._adopt(row)
        self.failed = True
        require(code == "0", "probe_exit")
        decoded: dict[str, Any] = {}
        for kind in ("INVENTORY", "RESULT"):
            lines = [line for line in output.splitlines() if line.startswith(f"CNES_R4_{kind}=")]
            require(lines, f"probe_{kind.lower()}")
            decoded[kind.lower()] = json.loads(lines[-1].split("=", 1)[1])
        require(decoded["result"]["schema_version"] == "cnesdata.r4.probe.v1", "probe_version")
        observed = {"container": row["inspect"], **decoded}
        row.setdefault("observations", []).append(observed)
        if self.first is None:
            self.first = {"container_id": row["id"], **decoded}
        self.save()
        self.failed = False
        return observed

    def remove(self, row: dict[str, Any]) -> None:
        """Remove somente pai confirmado e mantém filhos para recriação/cleanup."""
        observed = self._adopt(row, cleanup=True)
        if observed:
            self.command(["rm", "--force", observed["Id"]], cleanup=True)
        require(not self.inspect(row["name"], cleanup=True), "container_removal")
        row["removed"] = True
        self.save()

    def _remove_containers(self, errors: list[str]) -> None:
        for row in self.state["containers"]:
            if not row.get("removed"):
                try:
                    self.remove(row)
                except (RuntimeError, KeyError) as error:
                    errors.append(str(error))

    def _remove_volumes(self, errors: list[str]) -> None:
        for name, entry in self.state["volumes"].items():
            try:
                volume = self.inspect(name, "volume", True)
                if not volume:
                    continue
                if entry["kind"] == "named":
                    require(
                        volume["Labels"].get("io.cnesdata.r4.run") == self.token
                        and volume["Labels"].get("io.cnesdata.r4.phase") == self.phase,
                        "volume_ownership",
                    )
                require(
                    not entry.get("created") or volume["CreatedAt"] == entry["created"],
                    "volume_replaced",
                )
                self.command(["volume", "rm", name], cleanup=True)
                require(not self.inspect(name, "volume", True), "volume_removal")
            except (RuntimeError, KeyError) as error:
                errors.append(str(error))

    def _remaining(self, errors: list[str]) -> dict[str, Any]:
        remaining: dict[str, Any] = {"errors": errors, "containers": [], "volumes": []}
        names = {
            "container": [row["name"] for row in self.state["containers"]],
            "volume": list(self.state["volumes"]),
        }
        for kind, resources in names.items():
            remaining[f"{kind}s"].extend(self._present(kind, resources, errors))
        for key, command in (("containers", ["ps", "-aq"]), ("volumes", ["volume", "ls", "-q"])):
            try:
                output = self.command(
                    [*command, "--filter", f"label=io.cnesdata.r4.run={self.token}"], cleanup=True
                )
                remaining[key].extend(output.split())
            except RuntimeError as error:
                errors.append(str(error))
        return remaining

    def _present(self, kind: str, names: list[str], errors: list[str]) -> list[str]:
        present = []
        for name in names:
            try:
                if self.inspect(name, kind, True):
                    present.append(name)
            except (RuntimeError, KeyError) as error:
                errors.append(str(error))
        return present

    def close(self) -> None:
        """Limpa nomes exatos, inclusive filhos anônimos, e restaura sinais em finally."""
        errors: list[str] = []
        self.state["cleanup"] = {"errors": ["cleanup_interrupted"], "containers": [], "volumes": []}
        try:
            self._remove_containers(errors)
            self._remove_volumes(errors)
            self.state["cleanup"] = self._remaining(errors)
        finally:
            try:
                self._remove_config()
                self.state["cleanup"]["docker_config_absent"] = not self.config.exists()
                self.save()
                self._supplement()
            finally:
                for sig, previous in self.handlers.items():
                    signal.signal(sig, previous)
        remaining = self.state["cleanup"]
        require(
            not remaining["errors"]
            and not remaining["containers"]
            and not remaining["volumes"]
            and remaining["docker_config_absent"],
            "cleanup_not_empty",
        )

    def _remove_config(self) -> None:
        config = self.config / "config.json"
        require(config.read_bytes() == b"{}\n", "docker_config_changed")
        config.unlink()
        self.config.rmdir()

    def _supplement(self) -> None:
        if self.first is None:
            return
        supplement: dict[str, Any] = {
            "schema_version": "cnesdata.r4.runtime.v1",
            "build_json_sha256": self.build_hash,
            "image_id": self.image_id,
            "run_id": self.token,
            "phase": self.phase,
            "container_id": self.first["container_id"],
        }
        values = {
            "python_inventory": self.first["inventory"]["python"],
            "os_inventory": self.first["inventory"]["os"],
            "platform_inventory": self.first["inventory"]["platform"],
            "probe_result": self.first["result"],
            "cleanup_result": self.state["cleanup"],
        }
        for key, value in values.items():
            path = self.output / f"{key}.json"
            path.write_text(json.dumps(value, sort_keys=True) + "\n")
            supplement[key] = {"path": path.name, "sha256": digest(path)}
        path = self.output / "runtime-supplement.json"
        path.write_text(json.dumps(supplement, indent=2) + "\n")
        (self.output / "runtime-supplement.sha256").write_text(digest(path) + "\n")
