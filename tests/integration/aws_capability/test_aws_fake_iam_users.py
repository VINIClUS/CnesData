"""Usuários IAM e chaves de acesso da fronteira com estado: propagação por serviço."""

from pathlib import Path

import pytest

from tests.integration.aws_capability._b1_testing import BOUNDARY_ARN, NAME, TAG_SET
from tests.integration.aws_capability._probe_testing import ProbeLab, make_probe_lab
from tests.integration.aws_capability._service_contracts import CommandPort
from tests.integration.aws_capability.cli import Request

USER = f"{NAME}-key"
CREATE = {
    "UserName": USER,
    "Path": "/cnesdata-cap/",
    "PermissionsBoundary": BOUNDARY_ARN,
    "Tags": TAG_SET,
}
PROBES = {
    "sts": Request("sts", "get-caller-identity", {}),
    "dynamodb": Request("dynamodb", "list-tables", {"Limit": 1}),
    "s3": Request("s3api", "list-buckets", {"MaxBuckets": 1}),
}


def lab_with(tmp_path: Path, **options: object) -> ProbeLab:
    return make_probe_lab(tmp_path, "iam-trust", seeded=False, **options)


def iam(lab: ProbeLab, operation: str, payload: dict) -> tuple[bool, object]:
    reply = lab.aws.call(Request("iam", operation, payload), lab.context)
    return reply.ok, reply.data if reply.ok else reply.error and reply.error.code


def new_key(lab: ProbeLab) -> dict:
    assert iam(lab, "create-user", CREATE)[0]
    ok, data = iam(lab, "create-access-key", {"UserName": USER})
    assert ok
    assert isinstance(data, dict)
    return data["AccessKey"]


def keyed(lab: ProbeLab, key: dict) -> CommandPort:
    return lab.aws.session(
        {"AWS_ACCESS_KEY_ID": key["AccessKeyId"], "AWS_SECRET_ACCESS_KEY": key["SecretAccessKey"]}
    )


def codes(lab: ProbeLab, port: CommandPort) -> dict[str, str]:
    result = {}
    for service, request in PROBES.items():
        reply = port.call(request, lab.context)
        result[service] = "ok" if reply.ok else str(reply.error and reply.error.code)
    return result


def test_cria_usuario_com_path_boundary_e_tags_e_le_de_volta(tmp_path: Path) -> None:
    lab = lab_with(tmp_path)
    ok, data = iam(lab, "create-user", CREATE)
    assert ok
    assert isinstance(data, dict)
    assert data["User"]["UserName"] == USER
    assert iam(lab, "create-user", CREATE) == (False, "EntityAlreadyExists")
    _, user = iam(lab, "get-user", {"UserName": USER})
    assert isinstance(user, dict)
    assert user["User"]["Path"] == "/cnesdata-cap/"
    _, tags = iam(lab, "list-user-tags", {"UserName": USER, "MaxItems": 100})
    assert tags == {"Tags": TAG_SET, "IsTruncated": False}
    _, users = iam(lab, "list-users", {"PathPrefix": "/cnesdata-cap/", "MaxItems": 100})
    assert users == {
        "Users": [{"UserName": USER, "Path": "/cnesdata-cap/"}],
        "IsTruncated": False,
    }


@pytest.mark.parametrize(
    "change", [{"Path": "/"}, {"PermissionsBoundary": "other"}, {"Tags": []}]
)
def test_criacao_fora_do_formato_do_operador_falha_alto(tmp_path: Path, change: dict) -> None:
    lab = lab_with(tmp_path)
    with pytest.raises(AssertionError):
        iam(lab, "create-user", {**CREATE, **change})


def test_usuario_com_chave_nao_e_removido_ate_a_chave_sair(tmp_path: Path) -> None:
    lab = lab_with(tmp_path)
    key = new_key(lab)
    assert iam(lab, "delete-user", {"UserName": USER}) == (False, "DeleteConflict")
    _, listed = iam(lab, "list-access-keys", {"UserName": USER, "MaxItems": 100})
    assert listed == {
        "AccessKeyMetadata": [{"AccessKeyId": key["AccessKeyId"], "Status": "Active"}],
        "IsTruncated": False,
    }
    payload = {"UserName": USER, "AccessKeyId": key["AccessKeyId"]}
    assert iam(lab, "delete-access-key", payload)[0]
    assert iam(lab, "delete-user", {"UserName": USER})[0]
    assert iam(lab, "get-user", {"UserName": USER}) == (False, "NoSuchEntity")


def test_chave_ativa_e_reconhecida_e_negada_por_falta_de_permissao(tmp_path: Path) -> None:
    lab = lab_with(tmp_path)
    port = keyed(lab, new_key(lab))
    assert codes(lab, port) == {
        "sts": "ok",
        "dynamodb": "AccessDeniedException",
        "s3": "AccessDenied",
    }


def test_chave_inativa_e_recusada_como_credencial_desconhecida(tmp_path: Path) -> None:
    lab = lab_with(tmp_path)
    key = new_key(lab)
    port = keyed(lab, key)
    payload = {"UserName": USER, "AccessKeyId": key["AccessKeyId"], "Status": "Inactive"}
    assert iam(lab, "update-access-key", payload)[0]
    assert codes(lab, port) == {
        "sts": "InvalidClientTokenId",
        "dynamodb": "UnrecognizedClientException",
        "s3": "InvalidAccessKeyId",
    }
    _, listed = iam(lab, "list-access-keys", {"UserName": USER, "MaxItems": 100})
    assert isinstance(listed, dict)
    assert listed["AccessKeyMetadata"][0]["Status"] == "Inactive"


def test_propagacao_da_chave_tem_atraso_proprio_por_servico(tmp_path: Path) -> None:
    lab = lab_with(tmp_path, key_lag={"dynamodb": 4})
    port = keyed(lab, new_key(lab))
    assert codes(lab, port)["dynamodb"] == "UnrecognizedClientException"
    assert codes(lab, port)["dynamodb"] == "AccessDeniedException"


def test_desativacao_tem_atraso_proprio_por_servico(tmp_path: Path) -> None:
    lab = lab_with(tmp_path, key_lag={"s3": 4})
    key = new_key(lab)
    port = keyed(lab, key)
    codes(lab, port)
    payload = {"UserName": USER, "AccessKeyId": key["AccessKeyId"], "Status": "Inactive"}
    iam(lab, "update-access-key", payload)
    first = codes(lab, port)
    assert (first["sts"], first["s3"]) == ("InvalidClientTokenId", "AccessDenied")
    assert codes(lab, port)["s3"] == "InvalidAccessKeyId"


def test_chave_com_segredo_trocado_nao_abre_sessao(tmp_path: Path) -> None:
    lab = lab_with(tmp_path)
    key = new_key(lab)
    with pytest.raises(AssertionError):
        keyed(lab, {**key, "SecretAccessKey": "other"})


VARIANT_CODES = {
    "wrong_secret": {
        "sts": "SignatureDoesNotMatch",
        "dynamodb": "InvalidSignatureException",
        "s3": "SignatureDoesNotMatch",
    },
    "no_token": {
        "sts": "InvalidClientTokenId",
        "dynamodb": "UnrecognizedClientException",
        "s3": "InvalidAccessKeyId",
    },
    "forged_token": {
        "sts": "InvalidClientTokenId",
        "dynamodb": "UnrecognizedClientException",
        "s3": "InvalidToken",
    },
}


@pytest.mark.parametrize("name", list(VARIANT_CODES))
def test_variantes_do_operador_sao_recusadas_com_o_codigo_de_cada_servico(
    tmp_path: Path, name: str
) -> None:
    lab = lab_with(tmp_path)
    assert codes(lab, lab.aws.variant(name)) == VARIANT_CODES[name]


def test_variante_desconhecida_falha_alto(tmp_path: Path) -> None:
    lab = lab_with(tmp_path)
    with pytest.raises(AssertionError):
        lab.aws.variant("operator")
