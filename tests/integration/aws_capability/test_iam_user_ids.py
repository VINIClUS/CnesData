"""Identidade fechada de usuário IAM: envelope canônico distinto do role de mesmo nome."""

import json
from pathlib import Path

import pytest

from tests.integration.aws_capability._b1_testing import NAME
from tests.integration.aws_capability._resource_ids import (
    iam_child,
    iam_kind,
    iam_user,
    parse_iam_user,
)
from tests.integration.aws_capability.contracts import Resource, RunSpec, ServiceFailure

USER = f"{NAME}-key"


def spec(run_id: str = "a1b2c3d4") -> RunSpec:
    return RunSpec("111111111111", "us-east-2", run_id, 1060, Path("."))


def envelope(**changes: object) -> str:
    payload: dict[str, object] = {
        "v": 1,
        "run": "a1b2c3d4",
        "service": "iam",
        "root_id": USER,
        "parent_id": None,
        "kind": "iam.user",
        "child_id": None,
    }
    payload.update(changes)
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def test_usuario_vira_envelope_canonico_com_o_nome_como_raiz() -> None:
    resource = iam_user(spec(), USER)
    assert resource == Resource("iam", envelope(), USER)
    assert parse_iam_user(resource, spec()) == USER


def test_usuario_e_role_de_mesmo_nome_tem_identidades_distintas() -> None:
    operator = "cnesdata-cap-operator-0a1b2c3d"
    assert iam_user(spec(), operator) != Resource("iam", operator, operator)
    assert iam_user(spec(), operator).name == operator


@pytest.mark.parametrize(
    "changes",
    [
        {"run": "ffffffff"},
        {"service": "s3"},
        {"kind": "iam.inline-policy"},
        {"root_id": f"{NAME}-other"},
        {"parent_id": USER},
        {"child_id": {"policy_name": "p"}},
        {"v": 2},
        {"v": True},
    ],
)
def test_envelope_de_usuario_fora_do_formato_e_recusado(changes: dict[str, object]) -> None:
    with pytest.raises(ServiceFailure) as error:
        parse_iam_user(Resource("iam", envelope(**changes), USER), spec())
    assert error.value.args == ("service=resource_invalid",)


@pytest.mark.parametrize(
    "value", ["", "not-json", "[]", envelope()[:-1] + ',"extra":1}', '{"v":1,"v":1}']
)
def test_envelope_ilegivel_e_recusado(value: str) -> None:
    with pytest.raises(ServiceFailure):
        parse_iam_user(Resource("iam", value, USER), spec())


@pytest.mark.parametrize("name", ["", "a b", "a/b", "x" * 65, 7])
def test_nome_de_usuario_invalido_e_recusado(name: object) -> None:
    with pytest.raises(ServiceFailure):
        iam_user(spec(), name)  # type: ignore[arg-type]


def test_recurso_de_outro_servico_nao_e_usuario() -> None:
    with pytest.raises(ServiceFailure):
        parse_iam_user(Resource("s3", envelope(), USER), spec())


def test_tipo_iam_distingue_role_policy_inline_e_usuario() -> None:
    role = Resource("iam", NAME, NAME)
    assert iam_kind(role) == "iam.role"
    assert iam_kind(iam_child(role, spec(), "cap-p0")) == "iam.inline-policy"
    assert iam_kind(iam_user(spec(), USER)) == "iam.user"


@pytest.mark.parametrize("resource_id", ["other", "{", '{"kind":"iam.user"}', "[]"])
def test_tipo_iam_de_identidade_ilegivel_e_recusado(resource_id: str) -> None:
    with pytest.raises(ServiceFailure):
        iam_kind(Resource("iam", resource_id, NAME))
