"""Contratos públicos de recuperação; dados exclusivos de unidade."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from processor_container_support import ENVIRONMENT, FIXED_FLAGS
from processor_gate_unit_evidence import UNIT_IMAGE, UNIT_MARKER, UNIT_RUN
from r4_controller_unit_support import (
    ANON,
    CID,
    CREATED,
    PID,
    REAL_READ,
    Trial,
    assert_held,
    inert_group,
    io_fault,
    trial,
)

__all__ = ["inert_group", "trial"]


def _argv(trial: Trial, arguments: list[str]) -> list[str]:
    prefix = ["/usr/bin/docker", "--config", str(trial.root / "runtime/docker-config")]
    return [*prefix, "--context", "default", *arguments]


def _create_intent(trial: Trial) -> dict[str, Any]:
    row = trial.ledger["containers"][0]
    arguments = ["create", "--name", row["name"], "--cidfile", row["cidfile"], *FIXED_FLAGS]
    arguments += ["--label", f"io.cnesdata.r4.run={UNIT_RUN}", "--label"]
    arguments += ["io.cnesdata.r4.phase=green", "--read-only"]
    for key, value in {**ENVIRONMENT, "CNES_R4_RUN_TOKEN": UNIT_RUN}.items():
        arguments.extend(["--env", f"{key}={value}"])
    probe = Path(__file__).with_name("processor_container_probe.py").read_text()
    arguments.extend([UNIT_IMAGE, "-I", "-B", "-c", probe])
    reply = {"argv": _argv(trial, arguments), "code": 0, "stdout": CID + "\n", "stderr": ""}
    journal = [{"event": "started", "argv": reply["argv"]}, {"event": "finished", **reply}]
    (trial.root / "runtime/docker-commands.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in journal)
    )
    return reply


def test_invocacao_nao_aceita_hash_de_autoridade_divergente(trial: Trial) -> None:
    assert_held(trial, trial.invoke("recover", "0" * 64))


def test_remove_pai_e_filho_com_prova_duravel_de_ownership(trial: Trial) -> None:
    original = json.dumps(trial.ledger, sort_keys=True)
    result = trial.invoke()
    assert result.get("status") == "CLOSED", "owned_cleanup_capability_missing"
    assert CID not in trial.objects
    assert ANON not in trial.objects
    assert (
        json.dumps(json.loads((trial.root / "runtime/ledger.json").read_text()), sort_keys=True)
        == original
    )
    assert result.get("cleanup") == {"containers": [], "volumes": [], "configs_absent": True}
    events = [
        json.loads(line)
        for line in (trial.root / "supervisor/events.jsonl").read_text().splitlines()
    ]
    assert events
    assert all("sequence" in row and "operation_id" in row for row in events)


@pytest.mark.parametrize("owned", [True, False])
def test_volume_nomeado_exige_labels_e_intencao(trial: Trial, owned: bool) -> None:
    name = f"cnes-r4-{UNIT_RUN}-green-v0"
    trial.volume_name = name
    volume = trial.objects.pop(ANON)
    volume.update(
        Name=name,
        Labels={
            "io.cnesdata.r4.run": UNIT_RUN if owned else "other",
            "io.cnesdata.r4.phase": "green",
        },
    )
    trial.objects[name] = volume
    trial.ledger["volumes"] = {name: {"kind": "named", "created": CREATED}}
    for parent in (trial.ledger["containers"][0]["inspect"], trial.objects[CID]):
        parent["Mounts"][0].update(Name=name, Source=f"/var/lib/docker/volumes/{name}/_data")
    trial.ledger["commands"] = [
        {
            "argv": _argv(
                trial,
                [
                    "volume",
                    "create",
                    "--label",
                    f"io.cnesdata.r4.run={UNIT_RUN}",
                    "--label",
                    "io.cnesdata.r4.phase=green",
                    name,
                ],
            ),
            "code": 0,
            "stdout": name + "\n",
            "stderr": "",
        }
    ]
    reply = trial.ledger["commands"][0]
    events = [{"event": "started", "argv": reply["argv"]}, {"event": "finished", **reply}]
    (trial.root / "runtime/docker-commands.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in events)
    )
    result = trial.invoke()
    if owned:
        assert result.get("status") == "CLOSED", "named_cleanup_capability_missing"
        assert name not in trial.objects
    else:
        assert result.get("status") == "HELD"
        assert ["volume", "rm", name] not in trial.calls


@pytest.mark.parametrize("case", ["cid-ausente", "cid-duplo", "cid-divergente", "sem-intencao"])
def test_recusa_criacao_sem_atribuicao_terminal(trial: Trial, case: str) -> None:
    row = trial.ledger["containers"][0]
    cidfile = Path(row["cidfile"])
    if case == "cid-ausente":
        cidfile.unlink()
    elif case != "sem-intencao":
        cidfile.write_text((CID + "\n" + CID if case == "cid-duplo" else "c" * 64) + "\n")
    row.pop("id")
    row.pop("inspect")
    assert_held(trial, trial.invoke())


def test_recupera_pai_provisorio_e_persiste_filhos_antes_de_remover(trial: Trial) -> None:
    row = trial.ledger["containers"][0]
    row.pop("id")
    row.pop("inspect")
    trial.ledger["commands"] = [_create_intent(trial)]
    result = trial.invoke()
    assert result.get("status") == "CLOSED", "provisional_adoption_capability_missing"
    records = (trial.root / "supervisor/events.jsonl").read_text()
    assert records.index(ANON) < records.index('"rm"')


def test_interrupcao_na_adocao_nao_remove_pai_e_permite_retomada(trial: Trial) -> None:
    trial.ledger["commands"] = [_create_intent(trial)]
    for key in ("id", "inspect"):
        trial.ledger["containers"][0].pop(key)
    trial.fault = "adoption-inspect"
    assert_held(trial, trial.invoke())
    trial.fault = ""
    resumed = trial.invoke()
    assert resumed.get("status") == "CLOSED", "adoption_resume_capability_missing"
    assert ANON not in trial.objects


def test_filho_reutilizado_mantem_origem_duravel(trial: Trial) -> None:
    old = json.loads(json.dumps(trial.ledger["containers"][0]))
    origin = "d" * 64
    old.update(id=origin, removed=True)
    old["inspect"]["Id"] = origin
    old["cidfile"] = str(trial.root / "runtime/origin.cid")
    Path(old["cidfile"]).write_text(origin + "\n")
    current = trial.ledger["containers"][0]
    current["name"] += "-reuse"
    current["inspect"]["Name"] = "/" + current["name"]
    trial.objects.pop(old["name"])
    trial.objects[CID]["Name"] = "/" + current["name"]
    trial.objects[current["name"]] = trial.objects[CID]
    trial.ledger["containers"].insert(0, old)
    trial.ledger["volumes"][ANON]["parent"] = origin
    result = trial.invoke()
    assert result.get("status") == "CLOSED", "reused_origin_recovery_missing"
    stored = json.loads((trial.root / "runtime/ledger.json").read_text())
    assert stored["volumes"][ANON]["parent"] == origin


@pytest.mark.parametrize("known", [False, True])
def test_pai_ausente_exige_historico_dos_filhos(trial: Trial, known: bool) -> None:
    row = trial.ledger["containers"][0]
    trial.objects.pop(CID)
    trial.objects.pop(row["name"])
    if not known:
        row.pop("inspect")
        trial.ledger["volumes"].clear()
    result = trial.invoke()
    if known:
        assert result.get("status") == "CLOSED", "durable_child_recovery_missing"
    else:
        assert_held(trial, result)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("Id", "c" * 64),
        ("Image", "sha256:" + "d" * 64),
        ("Config.Image", "wrong"),
        ("Created", "later"),
        ("Config.Labels.io.cnesdata.r4.run", "foreign"),
        ("Mounts", []),
    ],
)
def test_recusa_substituicao_do_pai(trial: Trial, field: str, value: Any) -> None:
    if field.startswith("Config.Labels"):
        trial.objects[CID]["Config"]["Labels"]["io.cnesdata.r4.run"] = value
    else:
        target, _, key = field.rpartition(".")
        (trial.objects[CID][target] if target else trial.objects[CID])[key] = value
    assert_held(trial, trial.invoke())


@pytest.mark.parametrize(
    "case", ["created", "origin", "consumer", "unknown", "stopped", "query-error"]
)
def test_preserva_volume_com_cadeia_ou_consumidor_inseguro(trial: Trial, case: str) -> None:
    if case == "created":
        trial.objects[ANON]["CreatedAt"] = "later"
    if case == "origin":
        trial.ledger["volumes"][ANON]["parent"] = "f" * 64
    if case == "query-error":
        trial.fault = "consumer-query"
    if case in {"consumer", "unknown", "stopped"}:
        trial.objects["consumers"] = "e" * 64 + "\n"
    if case in {"consumer", "stopped"}:
        trial.objects["e" * 64] = {
            "Id": "e" * 64,
            "State": {"Running": case != "stopped"},
            "Config": {"Labels": {}},
            "Mounts": [{"Name": ANON}],
        }
    result = trial.invoke()
    assert result.get("status") == "HELD"
    assert ["volume", "rm", ANON] not in trial.calls
    assert ANON in trial.objects


@pytest.mark.parametrize("payload", ['{"event":', '{"sequence":2}\n', "missing"])
def test_recusa_journal_interrompido_ou_divergente(trial: Trial, payload: str) -> None:
    (trial.root / "supervisor/events.jsonl").write_text(payload)
    assert_held(trial, trial.invoke())


def test_cleanup_repetido_reinspeciona_ausencia_sem_renovar_origem(trial: Trial) -> None:
    first = trial.invoke()
    assert first.get("status") == "CLOSED", "idempotent_cleanup_capability_missing"
    removed = len([row for row in trial.calls if row[:2] == ["volume", "rm"]])
    second = trial.invoke()
    assert second.get("status") == "CLOSED"
    assert len([row for row in trial.calls if row[:2] == ["volume", "rm"]]) == removed


@pytest.mark.parametrize(
    "boundary",
    [
        "append",
        "fsync",
        "fsync-after",
        "file-fsync",
        "file-fsync-after",
        "dir-fsync",
        "dir-fsync-after",
        "replace",
        "replace-after",
        "unlink",
        "unlink-after",
    ],
)
def test_retomada_apos_interrupcao_duravel_fecha_somente_recursos_originais(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    events = trial.root / "supervisor/events.jsonl"
    if boundary == "append":
        events.mkdir()
    with io_fault(trial, monkeypatch, boundary):
        interrupted = trial.invoke()
    assert interrupted.get("status") == "HELD"
    if boundary == "append":
        events.rmdir()
    recovered = trial.invoke()
    assert recovered.get("status") == "CLOSED", "interrupted_cleanup_resume_missing"
    assert CID not in trial.objects
    assert ANON not in trial.objects


@pytest.mark.parametrize("operation", ["rm", "volume"])
def test_retomada_reconcilia_remocao_com_resposta_perdida(trial: Trial, operation: str) -> None:
    trial.fault = operation
    result = trial.invoke()
    assert result.get("status") == "HELD"
    trial.fault = ""
    resumed = trial.invoke()
    assert resumed.get("status") == "CLOSED", "lost_removal_response_resume_missing"
    assert CID not in trial.objects
    assert ANON not in trial.objects


def test_evento_started_sem_terminal_nao_e_promovido_pela_ausencia(trial: Trial) -> None:
    row = trial.ledger["containers"][0]
    trial.objects.pop(CID)
    trial.objects.pop(row["name"])
    trial.ledger["commands"] = [{"argv": _create_intent(trial)["argv"]}]
    (trial.root / "runtime/docker-commands.jsonl").write_text(
        json.dumps({"event": "started", **trial.ledger["commands"][0]}) + "\n"
    )
    assert_held(trial, trial.invoke())


@pytest.mark.parametrize("case", ["pid", "boot", "ticks", "live-descendant"])
def test_recusa_sinal_sem_identidade_e_prova_de_grupo(trial: Trial, case: str) -> None:
    process = trial.authority["process"]
    process["stopped"] = False
    process[
        {"pid": "pgid", "boot": "boot_id", "ticks": "start_ticks", "live-descendant": "stopped"}[
            case
        ]
    ] = {"pid": PID + 1, "boot": "other", "ticks": "99", "live-descendant": True}[case]
    trial.alive = True
    assert_held(trial, trial.invoke())
    assert not trial.signals


@pytest.mark.parametrize(("elapsed", "expected"), [(599, 1), (600, 0), (899, 0), (900, 0)])
def test_supervisao_preserva_reserva_cumulativa(trial: Trial, elapsed: int, expected: int) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = elapsed
    result = trial.invoke("supervise")
    if expected:
        assert result.get("status") == "CLOSED", "supervision_capability_missing"
        assert result.get("child_allowance_seconds") == expected, "supervision_capability_missing"
        assert trial.spawned
    else:
        assert_held(trial, result)


def test_green_contabiliza_baseline_e_nao_reabre_reserva_no_restart(trial: Trial) -> None:
    account = trial.authority["accounting"]
    account.update(elapsed_seconds=599, phase_elapsed_seconds={"baseline": 400, "green": 199})
    first = trial.invoke("supervise")
    assert first.get("status") == "CLOSED", "cumulative_supervision_capability_missing"
    assert first.get("child_allowance_seconds") == 1
    trial.clock = 1001.0
    second = trial.invoke("supervise")
    assert second.get("status") == "HELD"
    assert len(trial.spawned) == 1


def test_vinte_criacoes_sao_compartilhadas_entre_baseline_e_green(trial: Trial) -> None:
    baseline = [f"{value:064x}" for value in range(10)]
    green = [f"{value:064x}" for value in range(10, 20)]
    trial.authority["accounting"].update(
        container_ids=baseline + green, phase_container_ids={"baseline": baseline, "green": green}
    )
    result = trial.invoke("supervise")
    assert result.get("status") == "HELD"
    assert not trial.spawned


def test_restart_do_mesmo_id_nao_renova_seus_vinte_segundos(trial: Trial) -> None:
    trial.authority["accounting"]["id_deadlines"][CID] = 1020
    trial.clock = 1021.0
    trial.ledger["commands"] = [
        {"argv": _argv(trial, ["start", CID]), "code": 0, "stdout": "", "stderr": ""}
    ] * 2
    result = trial.invoke("supervise")
    assert result.get("status") == "HELD"
    assert trial.authority["accounting"]["id_deadlines"][CID] == 1020
    assert not trial.spawned


def test_tempo_de_cleanup_impede_falso_fechamento_apos_novecentos(trial: Trial) -> None:
    trial.authority["accounting"]["elapsed_seconds"] = 898
    trial.fault = "cleanup-timeout"
    result = trial.invoke()
    assert result.get("status") == "HELD"
    assert result.get("cleanup") is None


@pytest.mark.parametrize("case", ["twenty", "expired-id", "reboot", "missing-clock"])
def test_nao_renova_contagem_deadline_ou_relogio(trial: Trial, case: str) -> None:
    account = trial.authority["accounting"]
    if case == "twenty":
        account["container_ids"] = [f"{value:064x}" for value in range(20)]
    elif case == "expired-id":
        account["id_deadlines"][CID] = 999
    elif case == "reboot":
        account["boot_id"] = "other"
    else:
        account.pop("last_monotonic")
    assert_held(trial, trial.invoke("supervise"))


@pytest.mark.parametrize("case", ["bytes", "entry", "symlink", "transport"])
def test_preserva_configuracao_alterada_ou_erro_de_fronteira(trial: Trial, case: str) -> None:
    config = trial.root / "runtime/docker-config/config.json"
    if case == "bytes":
        config.write_text('{"auths":{"UNIT_FIXTURE_ONLY":{}}}\n')
    elif case == "entry":
        (config.parent / "unexpected").write_text(UNIT_MARKER)
    elif case == "symlink":
        config.unlink()
        config.symlink_to(trial.root / "unit-fixture-only/UNIT_FIXTURE_ONLY.txt")
    else:
        trial.fault = "transport"
    assert_held(trial, trial.invoke())
    assert config.exists()


@pytest.mark.parametrize(
    "boundary",
    [
        "append",
        "fsync",
        "fsync-after",
        "file-fsync",
        "file-fsync-after",
        "dir-fsync",
        "dir-fsync-after",
        "replace",
        "replace-after",
        "unlink",
        "unlink-after",
    ],
)
def test_falha_duravel_impede_falso_cleanup(
    trial: Trial, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    if boundary == "append":
        (trial.root / "supervisor/events.jsonl").mkdir()
    original = (trial.root / "runtime/ledger.json").read_bytes()
    with io_fault(trial, monkeypatch, boundary):
        result = trial.invoke()
    assert result.get("status") == "HELD"
    assert result.get("cleanup") is None
    assert (trial.root / "runtime/ledger.json").read_bytes() == original


def test_escrita_curta_nao_publica_evento_truncado(
    trial: Trial, monkeypatch: pytest.MonkeyPatch
) -> None:
    with io_fault(trial, monkeypatch, "short-write") as fault:
        result = trial.invoke()
    assert result.get("status") == "CLOSED", "short_write_recovery_capability_missing"
    assert fault.hits > 0
    events = (trial.root / "supervisor/events.jsonl").read_text().splitlines()
    assert events
    assert all(isinstance(json.loads(row), dict) for row in events)


def test_inventario_final_nao_autoriza_remover_objeto_desconhecido(trial: Trial) -> None:
    trial.objects["remaining"] = "e" * 64 + "\n"
    result = trial.invoke()
    assert result.get("status") == "HELD"
    assert not any("e" * 64 in args for args in trial.calls if "rm" in args)


@pytest.mark.integration
def test_para_grupo_inerte_antes_de_cleanup(
    trial: Trial, inert_group: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    route = trial.docker
    trial.alive = True

    def after_stop(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if argv[5:6] == ["rm"] or argv[5:7] == ["volume", "rm"]:
            for pid, ticks in inert_group["members"].items():
                try:
                    stat = REAL_READ(Path(f"/proc/{pid}/stat")).rsplit(")", 1)[1].split()
                    assert stat[19] == ticks
                    assert stat[0] == "Z", "docker_mutation_before_group_exit"
                except FileNotFoundError:
                    continue
            trial.alive = False
        return route(argv, **kwargs)

    monkeypatch.setattr(subprocess, "run", after_stop)
    trial.authority["process"] = {
        key: inert_group[key] for key in ("pid", "pgid", "start_ticks", "boot_id")
    }
    trial.authority["process"]["stopped"] = False
    result = trial.invoke()
    assert result.get("status") == "CLOSED", "owned_group_stop_capability_missing"
    assert inert_group["process"].poll() is not None
    assert result.get("process_stop", {}).get("group_empty") is True


@pytest.mark.integration
def test_nao_sinaliza_grupo_inerte_com_identidade_divergente(
    trial: Trial, inert_group: dict[str, Any]
) -> None:
    trial.authority["process"] = {
        key: inert_group[key] for key in ("pid", "pgid", "start_ticks", "boot_id")
    }
    trial.authority["process"].update(stopped=False, start_ticks="wrong")
    assert_held(trial, trial.invoke())
    assert inert_group["process"].poll() is None
