import copy
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from scripts.opentofu import prod_gates

type Node = dict[str, Any]

REPO = "111122223333.dkr.ecr.us-east-2.amazonaws.com/cnesdata-prod-processor"
LIVE = "sha256:" + "a" * 64
NEXT = "sha256:" + "b" * 64
MODES = ("unit", "recovery", "audit")
TASK = 'module.processing.aws_ecs_task_definition.processor["{}"]'
MACHINE = "module.processing.aws_sfn_state_machine.processor[0]"
RUNTIME_POLICY = 'module.runtime_iam.aws_iam_role_policy.runtime["audit"]'
STEP_POLICY = "module.processing.aws_iam_role_policy.step_functions_ecs[0]"
CONFIG = {"AWS_REGION": "us-east-2", "PROFILE": "aws"}


def _definitions(digest: str) -> str:
    return json.dumps([{"name": "processor", "image": f"{REPO}@{digest}"}])


def _state(digests: dict[str, str]) -> Node:
    resources = [
        {
            "address": TASK.format(mode),
            "type": "aws_ecs_task_definition",
            "values": {"container_definitions": _definitions(digest)},
        }
        for mode, digest in digests.items()
    ]
    return {
        "values": {
            "root_module": {
                "child_modules": [
                    {"address": "module.processing", "resources": resources},
                ]
            }
        }
    }


def _change(  # noqa: PLR0913
    address: str,
    actions: list[str],
    before: Node,
    after: Node,
    unknown: Node,
) -> Node:
    return {
        "address": address,
        "change": {
            "actions": actions,
            "before": before,
            "after": after,
            "after_unknown": unknown,
        },
    }


def _replace(mode: str, digest: str = NEXT) -> Node:
    before = {"arn": f"td/{mode}:55", "container_definitions": _definitions(LIVE), "cpu": "256"}
    after = {"container_definitions": _definitions(digest), "cpu": "256"}
    return _change(TASK.format(mode), ["delete", "create"], before, after, {"arn": True})


def _provider_task(mode: str, digest: str) -> Node:
    role = "arn:aws:iam::111122223333:role/cnesdata-prod-processor"
    volumes = [
        {
            "docker_volume_configuration": [],
            "efs_volume_configuration": [],
            "fsx_windows_file_server_volume_configuration": [],
            "host_path": "",
            "name": name,
            "s3files_volume_configuration": [],
        }
        for name in ("data", "logs", "tmp")
    ]
    return {
        "container_definitions": _definitions(digest),
        "cpu": "256",
        "ephemeral_storage": [],
        "execution_role_arn": f"{role}-execution",
        "family": f"cnesdata-prod-processor-{mode}",
        "memory": "512",
        "network_mode": "awsvpc",
        "placement_constraints": [],
        "proxy_configuration": [],
        "region": "us-east-2",
        "requires_compatibilities": ["FARGATE"],
        "runtime_platform": [{"cpu_architecture": "X86_64", "operating_system_family": "LINUX"}],
        "skip_destroy": True,
        "tags_all": {"Environment": "prod", "Project": "cnesdata"},
        "task_role_arn": f"{role}-{mode}",
        "track_latest": False,
        "volume": volumes,
    }


def _provider_replace(mode: str, digest: str = NEXT) -> Node:
    """Forma do replace nos plans reais do env/prod: o state guarda "" e {}, a config é null."""
    arn = f"arn:aws:ecs:us-east-2:111122223333:task-definition/cnesdata-prod-processor-{mode}"
    before = _provider_task(mode, LIVE) | {
        "arn": f"{arn}:53",
        "arn_without_revision": arn,
        "enable_fault_injection": False,
        "id": f"cnesdata-prod-processor-{mode}",
        "ipc_mode": "",
        "pid_mode": "",
        "revision": 53,
        "tags": {},
    }
    for volume in before["volume"]:
        volume["configure_at_launch"] = False
    after = _provider_task(mode, digest) | {"ipc_mode": None, "pid_mode": None, "tags": None}
    unknown = dict.fromkeys(
        ("arn", "arn_without_revision", "enable_fault_injection", "id", "revision"), True
    ) | {
        "ephemeral_storage": [],
        "placement_constraints": [],
        "proxy_configuration": [],
        "requires_compatibilities": [False],
        "runtime_platform": [{}],
        "tags_all": {},
        "volume": [
            {
                "configure_at_launch": True,
                "docker_volume_configuration": [],
                "efs_volume_configuration": [],
                "fsx_windows_file_server_volume_configuration": [],
                "s3files_volume_configuration": [],
            }
        ]
        * 3,
    }
    return _change(TASK.format(mode), ["delete", "create"], before, after, unknown)


def _update(address: str, key: str, extra: Node | None = None) -> Node:
    before = {key: "old", "name": "same"}
    after = {"name": "same"} | (extra or {})
    return _change(address, ["update"], before, after, {key: True})


def _noop(address: str) -> Node:
    return _change(address, ["no-op"], {"name": "x"}, {"name": "x"}, {})


def _plan(changes: list[Node], config: Node | None = None) -> Node:
    outputs = {} if config is None else {"api_runtime_config": {"value": config}}
    return {"resource_changes": changes, "planned_values": {"outputs": outputs}}


def _release_plan() -> list[Node]:
    return [
        *[_replace(mode) for mode in MODES],
        _update(MACHINE, "definition"),
        _noop(RUNTIME_POLICY),
        _noop("aws_s3_bucket.x"),
    ]


def test_digest_vivo_vem_das_tres_task_definitions_do_state() -> None:
    assert prod_gates.live_digest(_state(dict.fromkeys(MODES, LIVE))) == LIVE


def test_digest_vivo_divergente_entre_modos_e_recusado() -> None:
    with pytest.raises(prod_gates.GateError, match="live_digest=divergent"):
        prod_gates.live_digest(_state({"unit": LIVE, "recovery": NEXT, "audit": LIVE}))


def test_digest_vivo_ausente_e_recusado() -> None:
    with pytest.raises(prod_gates.GateError, match="live_digest=missing"):
        prod_gates.live_digest(_state({"unit": LIVE}))


def test_gate_a_aceita_plano_sem_mudanca_de_recurso() -> None:
    plan = _plan([_noop(TASK.format(mode)) for mode in MODES])

    assert prod_gates.gate_a(plan) == []
    assert prod_gates.summary(plan) == {"add": 0, "change": 0, "destroy": 0}


def test_gate_a_recusa_qualquer_mudanca_de_recurso() -> None:
    plan = _plan([_replace("unit"), _update(STEP_POLICY, "policy")])

    assert prod_gates.summary(plan) == {"add": 1, "change": 1, "destroy": 1}
    assert prod_gates.gate_a(plan) == [
        f"unexpected address={TASK.format('unit')} actions=delete,create",
        f"unexpected address={STEP_POLICY} actions=update",
    ]


def test_gate_b_aceita_release_que_so_troca_digest_e_rotas() -> None:
    assert prod_gates.gate_b(_plan(_release_plan()), NEXT) == []


@pytest.mark.parametrize(
    "address",
    [
        RUNTIME_POLICY,
        STEP_POLICY,
        "module.runtime_iam.aws_iam_role_policy.api[0]",
    ],
)
def test_gate_b_recusa_qualquer_mudanca_de_iam_na_release(address: str) -> None:
    plan = _plan([*_release_plan(), _update(address, "policy")])

    assert prod_gates.gate_b(plan, NEXT) == [f"unexpected address={address} actions=update"]


def test_gate_b_recusa_criacao_de_role() -> None:
    created = _change("module.runtime_iam.aws_iam_role.x[0]", ["create"], {}, {"name": "x"}, {})

    assert prod_gates.gate_b(_plan([*_release_plan(), created]), NEXT) == [
        "unexpected address=module.runtime_iam.aws_iam_role.x[0] actions=create",
    ]


def test_gate_b_exige_replace_das_tres_task_definitions() -> None:
    changes = [change for change in _release_plan() if change["address"] != TASK.format("audit")]

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"missing address={TASK.format('audit')} actions=delete,create",
    ]


def test_gate_b_exige_update_da_state_machine() -> None:
    changes = [change for change in _release_plan() if change["address"] != MACHINE]

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"missing address={MACHINE} actions=update",
    ]


def test_gate_b_aceita_o_replace_na_forma_real_do_provider() -> None:
    changes = [*[_provider_replace(mode) for mode in MODES], _update(MACHINE, "definition")]

    assert prod_gates.gate_b(_plan(changes), NEXT) == []


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("ipc_mode", "host"),
        ("pid_mode", "task"),
        ("tags", {"Owner": "x"}),
        ("cpu", None),
    ],
)
def test_gate_b_so_iguala_vazio_a_null_nos_atributos_normalizados(key: str, value: object) -> None:
    changes = [*[_provider_replace(mode) for mode in MODES], _update(MACHINE, "definition")]
    changes[0]["change"]["after"][key] = value
    changed = ",".join(sorted(["container_definitions", key]))

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"attributes address={TASK.format('unit')} changed={changed}",
    ]


def test_gate_b_recusa_recurso_fora_do_conjunto() -> None:
    extra = _update('module.runtime_iam.aws_iam_role.task["unit"]', "assume_role_policy")

    assert prod_gates.gate_b(_plan([*_release_plan(), extra]), NEXT) == [
        'unexpected address=module.runtime_iam.aws_iam_role.task["unit"] actions=update',
    ]


def test_gate_b_recusa_update_que_muda_outro_atributo() -> None:
    changes = _release_plan()
    changes[3] = _update(MACHINE, "definition", {"name": "other"})

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"attributes address={MACHINE} changed=definition,name",
    ]


def test_gate_b_recusa_task_definition_com_outro_digest() -> None:
    changes = _release_plan()
    changes[0] = _replace("unit", LIVE)

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"image address={TASK.format('unit')} expected={NEXT}",
    ]


def test_gate_b_recusa_task_definition_que_muda_alem_do_container() -> None:
    changes = _release_plan()
    changes[1]["change"]["after"]["cpu"] = "512"

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"attributes address={TASK.format('recovery')} changed=container_definitions,cpu",
    ]


def test_gate_b_recusa_delete_isolado() -> None:
    changes = _release_plan()
    changes[0] = copy.deepcopy(changes[0])
    changes[0]["change"]["actions"] = ["delete"]

    assert prod_gates.gate_b(_plan(changes), NEXT) == [
        f"missing address={TASK.format('unit')} actions=delete,create",
        f"unexpected address={TASK.format('unit')} actions=delete",
    ]


def test_config_compara_saida_do_plano_com_o_fixture() -> None:
    assert prod_gates.compare_config(_plan([], CONFIG), CONFIG) == []


def test_config_aceita_saida_crua_do_tofu_output() -> None:
    assert prod_gates.compare_config(CONFIG, CONFIG) == []


def test_config_lista_so_as_chaves_divergentes_sem_valores() -> None:
    actual = {"AWS_REGION": "us-east-1", "EXTRA": "x"}

    problems = prod_gates.compare_config(actual, CONFIG)

    assert problems == [
        "config key=AWS_REGION mismatch=value",
        "config key=EXTRA mismatch=unexpected",
        "config key=PROFILE mismatch=missing",
    ]
    assert not any(value in "".join(problems) for value in ("us-east-1", "us-east-2", "=x", "aws "))


def test_config_sem_a_saida_no_plano_e_recusada() -> None:
    with pytest.raises(prod_gates.GateError, match="api_runtime_config=missing"):
        prod_gates.compare_config(_plan([]), CONFIG)


def test_cli_gate_a_imprime_acoes_e_falha_com_mudanca(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(_plan([_replace("unit")])), encoding="utf-8")

    code = prod_gates.main(["gate-a", str(plan)])
    lines = capsys.readouterr().out.splitlines()

    assert code == 1
    assert f"change actions=delete,create address={TASK.format('unit')}" in lines
    assert "summary add=1 change=0 destroy=1" in lines
    assert "gate=a result=fail problems=1" in lines


def test_cli_gate_b_passa_com_release_valida(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(_plan(_release_plan())), encoding="utf-8")

    code = prod_gates.main(["gate-b", str(plan), NEXT])

    assert code == 0
    assert "gate=b result=pass problems=0" in capsys.readouterr().out.splitlines()


def test_cli_live_digest_imprime_o_digest(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "state.json"
    state.write_text(json.dumps(_state(dict.fromkeys(MODES, LIVE))), encoding="utf-8")

    assert prod_gates.main(["live-digest", str(state)]) == 0
    assert capsys.readouterr().out.strip() == LIVE


def test_cli_config_compara_com_o_fixture(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    document, fixture = tmp_path / "plan.json", tmp_path / "config.json"
    document.write_text(json.dumps(_plan([], CONFIG)), encoding="utf-8")
    fixture.write_text(json.dumps(CONFIG), encoding="utf-8")

    assert prod_gates.main(["config", str(document), str(fixture)]) == 0
    assert "config result=pass problems=0" in capsys.readouterr().out.splitlines()


WRAPPER = Path(__file__).resolve().parents[2] / "scripts/opentofu/prod_gates.sh"
# Built from fragments so the fake private value never appears in a tracked file.
PRIVATE_KEY = "arn:aws:kms:us-east-2:{}:key/{}".format(
    "".join(("8642", "0975", "3186")),
    "-".join(("86420975", "3186", "4420", "9753", "186420975318")),
)
PUBLIC_KEY = "arn:aws:kms:us-east-2:111122223333:key/00000000-0000-4000-8000-000000000002"
STUB = """#!/usr/bin/env bash
echo "$*" >> "${STUB_DIR}/argv"
case "$2" in
  show) [ "$#" -eq 3 ] && cat "${STUB_DIR}/state.json" || cat "${STUB_DIR}/plan.json" ;;
  init) echo "SENTINEL-INIT-OUT"; echo "SENTINEL-INIT-ERR" >&2 ;;
  plan)
    echo "SENTINEL-PLAN-OUT subnet-0123456789abcdef0"; echo "SENTINEL-PLAN-ERR" >&2
    [ ! -f "${STUB_DIR}/fail-plan" ] || exit 1
    for arg in "$@"; do case "${arg}" in -out=*) : > "${arg#-out=}" ;; esac; done ;;
esac
"""


def _wrapper(
    tmp_path: Path,
    plan: Node,
    *arguments: str,
    live_config: bool = True,
) -> subprocess.CompletedProcess[str]:
    stub = tmp_path / "bin"
    stub.mkdir()
    (stub / "tofu").write_text(STUB, encoding="utf-8")
    (stub / "tofu").chmod(0o755)
    (tmp_path / "state.json").write_text(json.dumps(_state(dict.fromkeys(MODES, LIVE))))
    (tmp_path / "plan.json").write_text(json.dumps(plan))
    (tmp_path / "prod.tfvars.json").write_text(json.dumps({"kms": PRIVATE_KEY}))
    fixture = tmp_path / "config.json"
    fixture.write_text(json.dumps(CONFIG))
    environment = {
        "PATH": f"{stub}:{os.environ['PATH']}",
        "STUB_DIR": str(tmp_path),
        "GATES_WORKDIR": str(tmp_path / "work"),
        "CNESDATA_TOFU_BACKEND_BUCKET": "state-bucket",
        "HOME": str(tmp_path),
    }
    if live_config:
        environment["CNESDATA_LIVE_CONFIG"] = str(fixture)
    return subprocess.run(  # noqa: S603
        [str(WRAPPER), *arguments],
        capture_output=True,
        check=False,
        env=environment,
        text=True,
    )


def test_wrapper_gate_a_planeja_no_digest_vivo_com_o_tfvars_privado(tmp_path: Path) -> None:
    tfvars = tmp_path / "prod.tfvars.json"
    result = _wrapper(tmp_path, _plan([_noop(TASK.format("unit"))], CONFIG), "gate-a", str(tfvars))
    calls = (tmp_path / "argv").read_text().splitlines()
    plans = [call for call in calls if " plan " in f" {call} "]

    assert result.returncode == 0, result.stdout + result.stderr
    assert f"live_digest={LIVE}" in result.stdout.splitlines()
    assert "gate=a result=pass problems=0" in result.stdout.splitlines()
    assert "config result=pass problems=0" in result.stdout.splitlines()
    assert len(plans) == 1
    assert f"-var-file={tfvars} -var image_digest={LIVE}" in plans[0]
    assert any("-lockfile=readonly" in call and "bucket=state-bucket" in call for call in calls)


def test_wrapper_gate_a_falha_com_config_divergente(tmp_path: Path) -> None:
    tfvars = str(tmp_path / "prod.tfvars.json")
    result = _wrapper(tmp_path, _plan([], {"AWS_REGION": "us-east-1"}), "gate-a", tfvars)

    assert result.returncode == 1
    assert "config result=fail problems=2" in result.stdout.splitlines()


@pytest.mark.parametrize(
    ("arguments", "live_config", "reason"),
    [
        (("gate-a",), True, "tfvars_missing"),
        (("gate-a", "ausente.tfvars.json"), True, "tfvars_missing"),
        (("gate-a", "{tfvars}"), False, "CNESDATA_LIVE_CONFIG_missing"),
        (("gate-b", "{tfvars}"), True, "digest_missing"),
        (("gate-c", "{tfvars}"), True, "mode"),
    ],
)
def test_wrapper_recusa_chamada_incompleta_antes_do_tofu(
    tmp_path: Path,
    arguments: tuple[str, ...],
    live_config: bool,
    reason: str,
) -> None:
    tfvars = str(tmp_path / "prod.tfvars.json")
    filled = [argument.format(tfvars=tfvars) for argument in arguments]
    result = _wrapper(tmp_path, _plan([]), *filled, live_config=live_config)

    assert result.returncode == 2
    assert f"reason={reason}" in result.stderr
    assert not (tmp_path / "argv").exists()


def test_wrapper_gate_b_recusa_o_digest_vivo(tmp_path: Path) -> None:
    result = _wrapper(tmp_path, _plan([]), "gate-b", str(tmp_path / "prod.tfvars.json"), LIVE)

    assert result.returncode == 2
    assert "error gate_b_digest=equals_live" in result.stderr


def test_wrapper_gate_b_avalia_o_plano_no_digest_pedido(tmp_path: Path) -> None:
    tfvars = str(tmp_path / "prod.tfvars.json")
    result = _wrapper(tmp_path, _plan(_release_plan()), "gate-b", tfvars, NEXT)

    assert result.returncode == 0, result.stdout + result.stderr
    assert f"plan_digest={NEXT}" in result.stdout.splitlines()
    assert "gate=b result=pass problems=0" in result.stdout.splitlines()


def test_wrapper_recusa_tfvars_que_vaza_identificador_antes_do_tofu(tmp_path: Path) -> None:
    leaking = tmp_path / "leak" / "prod.tfvars.json"
    leaking.parent.mkdir()
    leaking.write_text(json.dumps({"kms": PUBLIC_KEY}))
    result = _wrapper(tmp_path, _plan([]), "gate-b", str(leaking), NEXT)

    assert result.returncode == 1
    assert result.stdout.splitlines()[-1].startswith("privacy result=fail leaks=")
    assert not (tmp_path / "argv").exists()


def test_wrapper_nao_imprime_saida_do_tofu(tmp_path: Path) -> None:
    tfvars = str(tmp_path / "prod.tfvars.json")
    result = _wrapper(tmp_path, _plan(_release_plan()), "gate-b", tfvars, NEXT)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "SENTINEL" not in result.stdout + result.stderr
    assert "gate=b result=pass problems=0" in result.stdout.splitlines()


def test_wrapper_com_plan_falho_aponta_o_log_sem_imprimir_a_saida(tmp_path: Path) -> None:
    (tmp_path / "fail-plan").touch()
    result = _wrapper(tmp_path, _plan([]), "gate-b", str(tmp_path / "prod.tfvars.json"), NEXT)

    assert result.returncode == 1
    assert "SENTINEL" not in result.stdout + result.stderr
    assert f"error tofu=plan log={tmp_path / 'work'}/gate-b.plan.log" in result.stderr.splitlines()
