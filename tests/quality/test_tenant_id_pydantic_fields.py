"""Todo campo pydantic TenantId de pacotes e apps recusa componente de chave inválido."""

from __future__ import annotations

import importlib
import inspect
import typing
from pathlib import Path

import pytest
from pydantic import BaseModel, ValidationError

from cnes_domain.kernel.types import TenantId

_ROOT = Path(__file__).resolve().parents[2]
_INVALIDOS = ("a/b", "a#RUN#b", "a\\b", ".", "..", "")
_PISO = {
    "AcquireJobResponse",
    "JobStatusResponse",
    "ServingRequest",
    "ServingGrant",
    "CancelRunExecution",
    "ExecutionPermit",
    "RunUnitMessage",
    "StartRunExecution",
    "TenantOut",
    "AgentWhoamiResponse",
    "MembershipResponse",
    "EdgeIdentity",
    "RawEnqueueRequest",
    "BeginIdempotency",
}


def _modulos() -> list[str]:
    names: list[str] = []
    for src in sorted([*_ROOT.glob("packages/*/src"), *_ROOT.glob("apps/*/src")]):
        for path in sorted(src.rglob("*.py")):
            parts = path.relative_to(src).with_suffix("").parts
            names.append(".".join(parts).removesuffix(".__init__"))
    return names


def _tipado(annotation: object) -> bool:
    return annotation is TenantId or TenantId in typing.get_args(annotation)


def _campos() -> list[tuple[type[BaseModel], str]]:
    found: list[tuple[type[BaseModel], str]] = []
    for name in _modulos():
        module = importlib.import_module(name)
        for _, cls in inspect.getmembers(module, inspect.isclass):
            if cls.__module__ != name or not issubclass(cls, BaseModel):
                continue
            found.extend(
                (cls, field) for field, info in cls.model_fields.items() if _tipado(info.annotation)
            )
    return found


_CAMPOS = _campos()


def _aceita(model: type[BaseModel], field: str, value: str) -> bool:
    try:
        model.__pydantic_validator__.validate_assignment(model.model_construct(), field, value)
    except ValidationError as error:
        return all(item["loc"] != (field,) for item in error.errors())
    except AttributeError:
        return True
    return True


def test_descoberta_encontra_os_modelos_conhecidos() -> None:
    assert {model.__name__ for model, _ in _CAMPOS} >= _PISO


@pytest.mark.parametrize(
    ("model", "field"), _CAMPOS, ids=[f"{model.__name__}.{field}" for model, field in _CAMPOS]
)
def test_campo_tenant_id_recusa_componente_de_chave_invalido(
    model: type[BaseModel], field: str
) -> None:
    assert [value for value in _INVALIDOS if _aceita(model, field, value)] == []
