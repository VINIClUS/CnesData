"""Validação fechada das identidades de filhos Cognito, S3, IAM e usuários IAM."""

import json
import re
from collections.abc import Mapping
from typing import TypeGuard

from tests.integration.aws_capability._service_cognito import _is_regional_pool_id
from tests.integration.aws_capability.contracts import Resource, RunSpec, ServiceFailure

_FIELDS = {"v", "run", "service", "root_id", "parent_id", "kind", "child_id"}
_CHILD_FIELDS = {
    "cognito.client": {"client_id"},
    "cognito.domain": {"domain"},
    "cognito.server": {"identifier"},
    "cognito.user": {"username"},
    "cognito.branding": {"client_id", "branding_id"},
}
_IAM_USER_NAME = re.compile(r"[\w+=,.@-]{1,64}", re.ASCII)
_S3_CHILD_FIELDS = {
    "s3.version": {"key", "version_id"},
    "s3.marker": {"key", "version_id"},
    "s3.upload": {"key", "upload_id"},
}


def parse_cognito_client(resource: Resource, spec: RunSpec) -> tuple[Resource, str]:
    """Returns:
    Root e client ID após validação fechada do envelope.
    Raises:
    ServiceFailure: identidade inválida.
    """
    root, kind, child = parse_cognito_child(resource, spec)
    if kind != "cognito.client":
        raise ServiceFailure("service=resource_invalid")
    return root, child["client_id"]


def parse_cognito_child(resource: Resource, spec: RunSpec) -> tuple[Resource, str, dict[str, str]]:
    """Returns:
    Root, tipo e identidade após validação fechada do filho e pai.
    Raises:
    ServiceFailure: identidade inválida.
    """
    if resource.service != "cognito" or not isinstance(resource.name, str) or not resource.name:
        raise ServiceFailure("service=resource_invalid")
    payload = _decode(resource.resource_id)
    _validate_scope(payload, spec)
    root_id = payload["root_id"]
    if not isinstance(root_id, str) or not _is_regional_pool_id(root_id, spec.region):
        raise ServiceFailure("service=resource_invalid")
    kind, child = _child_identity(payload["kind"], payload["child_id"])
    root = Resource("cognito", root_id, resource.name)
    parent_id = root_id
    if kind == "cognito.branding":
        parent_id = cognito_child(
            root, spec, "cognito.client", {"client_id": child["client_id"]}
        ).resource_id
    if payload["parent_id"] != parent_id:
        raise ServiceFailure("service=resource_invalid")
    return root, kind, child


def cognito_child(root: Resource, spec: RunSpec, kind: str, child: Mapping[str, str]) -> Resource:
    """Returns:
    Candidato Cognito com envelope canônico, sem prova de posse.
    """
    parent_id = root.resource_id
    if kind == "cognito.branding":
        parent_id = cognito_child(
            root, spec, "cognito.client", {"client_id": child["client_id"]}
        ).resource_id
    payload = {
        "v": 1,
        "run": spec.run_id,
        "service": "cognito",
        "root_id": root.resource_id,
        "parent_id": parent_id,
        "kind": kind,
        "child_id": dict(child),
    }
    resource = Resource(
        "cognito", json.dumps(payload, sort_keys=True, separators=(",", ":")), root.name
    )
    parse_cognito_child(resource, spec)
    return resource


def parse_s3_child(resource: Resource, spec: RunSpec) -> tuple[Resource, str, dict[str, str]]:
    """Returns:
    Root, tipo e identidade após validação fechada do filho S3.
    Raises:
    ServiceFailure: identidade inválida.
    """
    if resource.service != "s3" or not isinstance(resource.name, str) or not resource.name:
        raise ServiceFailure("service=resource_invalid")
    payload, kind, child = _s3_parts(resource.resource_id)
    if payload["run"] != spec.run_id or payload["service"] != "s3":
        raise ServiceFailure("service=resource_invalid")
    root_id = payload["root_id"]
    if not isinstance(root_id, str) or not root_id:
        raise ServiceFailure("service=resource_invalid")
    return Resource("s3", root_id, resource.name), kind, child


def s3_logical_identity(resource: Resource) -> tuple[str, ...] | Resource:
    """Returns:
    Chave lógica fechada para o guard das coleções S3.
    Raises:
    ServiceFailure: identidade inválida.
    """
    if (
        resource.service != "s3"
        or not isinstance(resource.resource_id, str)
        or not resource.resource_id.lstrip().startswith("{")
    ):
        return resource
    if not isinstance(resource.name, str) or not resource.name:
        raise ServiceFailure("service=resource_invalid")
    payload, kind, child = _s3_parts(resource.resource_id)
    root_id = payload["root_id"]
    if not isinstance(root_id, str) or not root_id:
        raise ServiceFailure("service=resource_invalid")
    if kind in {"s3.version", "s3.marker"}:
        return ("s3.version", root_id, child["key"], child["version_id"])
    return ("s3.upload", root_id, child["key"], child["upload_id"])


def s3_child(root: Resource, spec: RunSpec, kind: str, child: Mapping[str, str]) -> Resource:
    """Returns:
    Candidato S3 com envelope canônico, sem prova de posse.
    Raises:
    ServiceFailure: identidade inválida.
    """
    if root.service != "s3" or not isinstance(root.resource_id, str) or not root.resource_id:
        raise ServiceFailure("service=resource_invalid")
    if not isinstance(root.name, str) or not root.name:
        raise ServiceFailure("service=resource_invalid")
    if kind not in _S3_CHILD_FIELDS:
        raise ServiceFailure("service=resource_invalid")
    payload = {
        "v": 1,
        "run": spec.run_id,
        "service": "s3",
        "root_id": root.resource_id,
        "parent_id": root.resource_id,
        "kind": kind,
        "child_id": dict(child),
    }
    resource = Resource("s3", json.dumps(payload, sort_keys=True, separators=(",", ":")), root.name)
    parse_s3_child(resource, spec)
    return resource


def _child_identity(kind: object, raw: object) -> tuple[str, dict[str, str]]:
    if not isinstance(kind, str) or kind not in _CHILD_FIELDS:
        raise ServiceFailure("service=resource_invalid")
    if not isinstance(raw, Mapping) or set(raw) != _CHILD_FIELDS[kind]:
        raise ServiceFailure("service=resource_invalid")
    child: dict[str, str] = {}
    for key in _CHILD_FIELDS[kind]:
        value = raw[key]
        if not isinstance(value, str) or not value:
            raise ServiceFailure("service=resource_invalid")
        child[key] = value
    return kind, child


def _decode(value: str) -> Mapping[str, object]:
    try:
        payload = json.loads(value, object_pairs_hook=_object)
    except (TypeError, ValueError, RecursionError):
        raise ServiceFailure("service=resource_invalid") from None
    if not isinstance(payload, Mapping) or set(payload) != _FIELDS:
        raise ServiceFailure("service=resource_invalid")
    return payload


def _s3_parts(value: str) -> tuple[Mapping[str, object], str, dict[str, str]]:
    payload = _decode(value)
    if type(payload["v"]) is not int or payload["v"] != 1:
        raise ServiceFailure("service=resource_invalid")
    if payload["service"] != "s3":
        raise ServiceFailure("service=resource_invalid")
    root_id = payload["root_id"]
    if not isinstance(root_id, str) or not root_id:
        raise ServiceFailure("service=resource_invalid")
    kind = payload["kind"]
    if not isinstance(kind, str) or kind not in _S3_CHILD_FIELDS:
        raise ServiceFailure("service=resource_invalid")
    if payload["parent_id"] != root_id:
        raise ServiceFailure("service=resource_invalid")
    return payload, kind, _s3_identity(kind, payload["child_id"])


def _s3_identity(kind: str, raw: object) -> dict[str, str]:
    if not isinstance(raw, Mapping) or set(raw) != _S3_CHILD_FIELDS[kind]:
        raise ServiceFailure("service=resource_invalid")
    child: dict[str, str] = {}
    for key in _S3_CHILD_FIELDS[kind]:
        value = raw[key]
        if not isinstance(value, str) or not value:
            raise ServiceFailure("service=resource_invalid")
        child[key] = value
    return child


def _validate_scope(payload: Mapping[str, object], spec: RunSpec) -> None:
    if type(payload["v"]) is not int or payload["v"] != 1:
        raise ServiceFailure("service=resource_invalid")
    if payload["run"] != spec.run_id or payload["service"] != "cognito":
        raise ServiceFailure("service=resource_invalid")


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate")
        result[key] = value
    return result


def parse_iam_child(resource: Resource, spec: RunSpec) -> tuple[Resource, str]:
    """Returns:
    Root e nome da policy após validação fechada do envelope IAM.
    Raises:
    ServiceFailure: identidade inválida.
    """
    payload = _decode(resource.resource_id)
    if (
        resource.service != "iam"
        or type(payload["v"]) is not int
        or payload["v"] != 1
        or payload["run"] != spec.run_id
        or payload["service"] != "iam"
        or payload["kind"] != "iam.inline-policy"
    ):
        raise ServiceFailure("service=resource_invalid")
    root_id = payload["root_id"]
    if (
        not isinstance(root_id, str)
        or not root_id
        or root_id != resource.name
        or payload["parent_id"] != root_id
    ):
        raise ServiceFailure("service=resource_invalid")
    child = payload["child_id"]
    if not isinstance(child, Mapping) or set(child) != {"policy_name"}:
        raise ServiceFailure("service=resource_invalid")
    name = child["policy_name"]
    if not valid_iam_policy_name(name):
        raise ServiceFailure("service=resource_invalid")
    return Resource("iam", root_id, root_id), name


def valid_iam_policy_name(value: object) -> TypeGuard[str]:
    """Returns:
    Indicação de nome válido conforme o modelo IAM.
    """
    return (
        isinstance(value, str)
        and 1 <= len(value) <= 128
        and bool(re.fullmatch(r"[\w+=,.@-]+", value))
    )


def iam_child(root: Resource, spec: RunSpec, policy_name: str) -> Resource:
    """Returns:
    Candidato inline-policy com envelope canônico, sem prova de posse.
    Raises:
    ServiceFailure: identidade inválida.
    """
    payload = {
        "v": 1,
        "run": spec.run_id,
        "service": "iam",
        "root_id": root.resource_id,
        "parent_id": root.resource_id,
        "kind": "iam.inline-policy",
        "child_id": {"policy_name": policy_name},
    }
    resource = Resource(
        root.service, json.dumps(payload, sort_keys=True, separators=(",", ":")), root.name
    )
    parse_iam_child(resource, spec)
    return resource


def iam_user(spec: RunSpec, name: str) -> Resource:
    """Returns:
    Identidade canônica de usuário IAM, distinta do role de mesmo nome.
    Raises:
    ServiceFailure: nome inválido.
    """
    payload = {
        "v": 1,
        "run": spec.run_id,
        "service": "iam",
        "root_id": name,
        "parent_id": None,
        "kind": "iam.user",
        "child_id": None,
    }
    resource = Resource("iam", json.dumps(payload, sort_keys=True, separators=(",", ":")), name)
    parse_iam_user(resource, spec)
    return resource


def parse_iam_user(resource: Resource, spec: RunSpec) -> str:
    """Returns:
    Nome do usuário após validação fechada do envelope.
    Raises:
    ServiceFailure: identidade inválida.
    """
    payload = _decode(resource.resource_id)
    if (
        resource.service != "iam"
        or type(payload["v"]) is not int
        or payload["v"] != 1
        or payload["run"] != spec.run_id
        or payload["service"] != "iam"
        or payload["kind"] != "iam.user"
        or payload["parent_id"] is not None
        or payload["child_id"] is not None
    ):
        raise ServiceFailure("service=resource_invalid")
    name = payload["root_id"]
    if not isinstance(name, str) or _IAM_USER_NAME.fullmatch(name) is None:
        raise ServiceFailure("service=resource_invalid")
    if name != resource.name:
        raise ServiceFailure("service=resource_invalid")
    return name


def iam_kind(resource: Resource) -> str:
    """Returns: iam.role, iam.inline-policy ou iam.user; Raises: ServiceFailure se ilegível."""
    if resource.resource_id == resource.name:
        return "iam.role"
    kind = _decode(resource.resource_id)["kind"]
    if not isinstance(kind, str) or kind not in {"iam.inline-policy", "iam.user"}:
        raise ServiceFailure("service=resource_invalid")
    return kind
