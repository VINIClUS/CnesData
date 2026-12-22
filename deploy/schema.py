"""Validador do subconjunto de JSON Schema 2020-12 usado pelos contratos de deploy."""

from __future__ import annotations

import re
from datetime import datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

_ANNOTATIONS = ("$schema", "$id", "title", "description", "$defs")
_SUBSCHEMA_MAPS = ("properties", "patternProperties", "$defs")
_SUBSCHEMAS = ("propertyNames", "additionalProperties")
_MEMBER_KEYWORDS = ("properties", "patternProperties", "additionalProperties")
_DATE_TIME = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})"
)
_TYPES: dict[str, Callable[[Any], bool]] = {
    "object": lambda value: isinstance(value, dict),
    "array": lambda value: isinstance(value, list),
    "string": lambda value: isinstance(value, str),
    "integer": lambda value: isinstance(value, int) and not isinstance(value, bool),
    "boolean": lambda value: isinstance(value, bool),
    "null": lambda value: value is None,
}


class SchemaError(ValueError):
    pass


class ValidationError(ValueError):
    pass


def check_schema(schema: Mapping[str, Any]) -> None:
    """Raises:
    SchemaError: palavra-chave, tipo, formato ou $ref fora do subconjunto suportado.
    """
    for keyword, value in schema.items():
        if keyword not in _CHECKS and keyword not in _ANNOTATIONS + _MEMBER_KEYWORDS:
            raise SchemaError(f"schema=unsupported keyword={keyword}")
        if keyword in _SUBSCHEMA_MAPS:
            for item in value.values():
                check_schema(item)
        elif keyword in _SUBSCHEMAS and isinstance(value, dict):
            check_schema(value)
    _check_values(schema)


def validate(schema: Mapping[str, Any], document: Any) -> None:
    """Raises:
    SchemaError: schema fora do subconjunto suportado.
    ValidationError: documento fora do schema, com o caminho JSON do primeiro desvio.
    """
    check_schema(schema)
    _validate(schema, document, (schema, "$"))


def _check_values(schema: Mapping[str, Any]) -> None:
    kinds = schema.get("type", "object")
    if any(kind not in _TYPES for kind in ([kinds] if isinstance(kinds, str) else kinds)):
        raise SchemaError(f"schema=unsupported type={kinds}")
    if schema.get("format", "uri") not in {"uri", "date-time"}:
        raise SchemaError(f"schema=unsupported format={schema['format']}")
    reference = schema.get("$ref", "#/")
    if not reference.startswith("#/"):
        raise SchemaError(f"schema=unsupported ref={reference}")


def _validate(
    schema: Mapping[str, Any], value: Any, context: tuple[Mapping[str, Any], str]
) -> None:
    for keyword, expected in schema.items():
        check = _CHECKS.get(keyword)
        if check is not None:
            check(expected, value, context)
    if isinstance(value, dict) and any(keyword in schema for keyword in _MEMBER_KEYWORDS):
        _members(schema, value, context)


def _fail(path: str, reason: str) -> ValidationError:
    return ValidationError(f"schema=invalid path={path} reason={reason}")


def _type(expected: str | list[str], value: Any, context: tuple[Any, str]) -> None:
    kinds = [expected] if isinstance(expected, str) else expected
    if not any(_TYPES[kind](value) for kind in kinds):
        raise _fail(context[1], "type")


def _const(expected: Any, value: Any, context: tuple[Any, str]) -> None:
    if type(value) is not type(expected) or value != expected:
        raise _fail(context[1], "const")


def _enum(expected: list[Any], value: Any, context: tuple[Any, str]) -> None:
    if not any(type(value) is type(item) and value == item for item in expected):
        raise _fail(context[1], "enum")


def _pattern(expected: str, value: Any, context: tuple[Any, str]) -> None:
    if isinstance(value, str) and re.fullmatch(expected, value) is None:
        raise _fail(context[1], "pattern")


def _format(expected: str, value: Any, context: tuple[Any, str]) -> None:
    if isinstance(value, str) and not _FORMATS[expected](value):
        raise _fail(context[1], "format")


def _minimum(expected: int, value: Any, context: tuple[Any, str]) -> None:
    if _TYPES["integer"](value) and value < expected:
        raise _fail(context[1], "minimum")


def _min_properties(expected: int, value: Any, context: tuple[Any, str]) -> None:
    if isinstance(value, dict) and len(value) < expected:
        raise _fail(context[1], "minProperties")


def _required(expected: list[str], value: Any, context: tuple[Any, str]) -> None:
    if isinstance(value, dict):
        for name in expected:
            if name not in value:
                raise _fail(f"{context[1]}.{name}", "required")


def _property_names(expected: Mapping[str, Any], value: Any, context: tuple[Any, str]) -> None:
    if isinstance(value, dict):
        for name in value:
            try:
                _validate(expected, name, context)
            except ValidationError as error:
                raise _fail(context[1], "propertyNames") from error


def _members(
    schema: Mapping[str, Any], value: dict[str, Any], context: tuple[Mapping[str, Any], str]
) -> None:
    root, path = context
    for name, item in value.items():
        _validate(_member_schema(schema, name, f"{path}.{name}"), item, (root, f"{path}.{name}"))


def _member_schema(schema: Mapping[str, Any], name: str, path: str) -> Mapping[str, Any]:
    if name in schema.get("properties", {}):
        return schema["properties"][name]
    for pattern, item in schema.get("patternProperties", {}).items():
        if re.fullmatch(pattern, name) is not None:
            return item
    extra = schema.get("additionalProperties", True)
    if extra is False:
        raise _fail(path, "additionalProperties")
    return extra if isinstance(extra, dict) else {}


def _ref(expected: str, value: Any, context: tuple[Mapping[str, Any], str]) -> None:
    root, path = context
    target: Any = root
    for part in expected.removeprefix("#/").split("/"):
        target = target.get(part) if isinstance(target, dict) else None
    if not isinstance(target, dict):
        raise SchemaError(f"schema=unresolved ref={expected}")
    _validate(target, value, (root, path))


def _is_date_time(value: str) -> bool:
    if _DATE_TIME.fullmatch(value) is None:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _is_uri(value: str) -> bool:
    parts = urlsplit(value)
    return bool(parts.scheme) and bool(parts.netloc)


_FORMATS: dict[str, Callable[[str], bool]] = {"date-time": _is_date_time, "uri": _is_uri}
_CHECKS: dict[str, Callable[[Any, Any, tuple[Any, str]], None]] = {
    "type": _type,
    "const": _const,
    "enum": _enum,
    "pattern": _pattern,
    "format": _format,
    "minimum": _minimum,
    "minProperties": _min_properties,
    "required": _required,
    "propertyNames": _property_names,
    "$ref": _ref,
}
