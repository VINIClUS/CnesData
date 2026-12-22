"""Whitelist do vulture: o que framework ou runtime chamam sem referência por nome."""

FRAMEWORK_DECORATORS = (
    "@computed_field",
    "@field_serializer",
    "@field_validator",
    "@model_serializer",
    "@model_validator",
)
ROUTE_FACTORIES = ("fastapi.APIRouter", "fastapi.FastAPI")
PROTOCOL_BASES = ("typing.Protocol",)
FIELD_CLASS_BASES = ("enum.Enum", "enum.StrEnum", "pandera.DataFrameModel", "pydantic.BaseModel")
FIELD_CLASS_DECORATORS = ("dataclasses.dataclass",)
RUNTIME_HOOKS = ("__getattr__",)
