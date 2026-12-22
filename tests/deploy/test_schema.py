"""Validador do subconjunto de JSON Schema usado pelos contratos de deploy."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from deploy.schema import SchemaError, ValidationError, check_schema, validate

ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = (
    ROOT / "deploy/release.schema.json",
    ROOT / "docs/contracts/dumpagent-update-manifest.schema.json",
)

OBJECT: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["name", "count"],
    "properties": {
        "name": {"type": "string", "pattern": "^[a-z]+$"},
        "count": {"type": "integer", "minimum": 1},
        "kind": {"enum": ["a", "b"]},
        "version": {"const": 1},
        "when": {"type": "string", "format": "date-time"},
        "link": {"type": "string", "format": "uri"},
        "refs": {"$ref": "#/$defs/refs"},
    },
    "$defs": {
        "refs": {
            "type": "object",
            "minProperties": 1,
            "propertyNames": {"pattern": "^x-[a-z]+$"},
            "patternProperties": {"^x-[a-z]+$": {"type": "string"}},
            "additionalProperties": False,
        }
    },
}


def test_aceita_documento_dentro_do_subconjunto() -> None:
    document = {
        "name": "abc",
        "count": 2,
        "kind": "a",
        "version": 1,
        "when": "2026-12-14T10:00:00Z",
        "link": "https://example.test/x",
        "refs": {"x-a": "y"},
    }
    validate(OBJECT, document)


@pytest.mark.parametrize(
    ("document", "path"),
    [
        ({"name": "abc"}, "$.count"),
        ({"name": "abc", "count": 2, "extra": 1}, "$.extra"),
        ({"name": "ABC", "count": 2}, "$.name"),
        ({"name": "abc", "count": 0}, "$.count"),
        ({"name": "abc", "count": True}, "$.count"),
        ({"name": "abc", "count": 2, "kind": "c"}, "$.kind"),
        ({"name": "abc", "count": 2, "version": 2}, "$.version"),
        ({"name": "abc", "count": 2, "when": "ontem"}, "$.when"),
        ({"name": "abc", "count": 2, "link": "sem-esquema"}, "$.link"),
        ({"name": "abc", "count": 2, "refs": {}}, "$.refs"),
        ({"name": "abc", "count": 2, "refs": {"y": "z"}}, "$.refs"),
        ({"name": "abc", "count": 2, "refs": {"x-a": 1}}, "$.refs.x-a"),
        ([], "$"),
    ],
)
def test_recusa_documento_fora_do_schema_com_caminho(document: Any, path: str) -> None:
    with pytest.raises(ValidationError, match=f"path={path.replace('$', '[$]')} "):
        validate(OBJECT, document)


def test_pattern_casa_a_string_inteira_sem_newline_final() -> None:
    with pytest.raises(ValidationError, match=r"path=[$][.]name reason=pattern"):
        validate(OBJECT, {"name": "abc\n", "count": 2})


def test_pattern_properties_casa_o_nome_inteiro_sem_newline_final() -> None:
    schema = {
        "type": "object",
        "additionalProperties": False,
        "patternProperties": {"^x-[a-z]+$": {"type": "integer"}},
    }
    validate(schema, {"x-a": 1})
    with pytest.raises(ValidationError, match="reason=additionalProperties"):
        validate(schema, {"x-a\n": 1})


def test_recusa_palavra_chave_fora_do_subconjunto() -> None:
    with pytest.raises(SchemaError, match="keyword=oneOf"):
        validate({"oneOf": [{"type": "string"}]}, "x")


def test_recusa_ref_fora_do_documento() -> None:
    with pytest.raises(SchemaError, match="ref="):
        validate({"$ref": "https://example.test/schema"}, "x")


@pytest.mark.parametrize("path", SCHEMAS, ids=lambda path: path.name)
def test_schemas_versionados_usam_so_o_subconjunto(path: Path) -> None:
    check_schema(json.loads(path.read_text(encoding="utf-8")))


def test_palavra_chave_desconhecida_aninhada_e_recusada_antes_de_validar() -> None:
    nested = {"type": "object", "properties": {"a": {"type": "string", "maxLength": 3}}}
    with pytest.raises(SchemaError, match="keyword=maxLength"):
        validate(nested, {})


@pytest.mark.parametrize("version", ["v\uff11.2.3", "v1.\u0662.3", "v1.2.3-rc.\uff11"])
def test_manifesto_recusa_versao_com_digito_nao_ascii(version: str) -> None:
    schema = json.loads(SCHEMAS[1].read_text(encoding="utf-8"))

    with pytest.raises(ValidationError, match="reason=pattern"):
        validate({**schema["$defs"]["semver"], "$defs": {}}, version)
