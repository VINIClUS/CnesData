"""Codemod LibCST: troca anotações `str` por NewType de domínio pelo nome do símbolo."""
# ruff: noqa: N802 - os métodos leave_<Nó> têm o nome exigido pelo LibCST

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING

import libcst as cst
from libcst.codemod import CodemodContext, VisitorBasedCodemodCommand
from libcst.codemod.visitors import AddImportsVisitor

from scripts.codemods.pyright_literal_sites import is_string_expr, sites_from_pyright, wrap_sites

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    from scripts.codemods.pyright_literal_sites import LiteralSite

logger = logging.getLogger(__name__)

DEFAULT_MAP = {"tenant_id": "TenantId"}
DEFAULT_MODULE = "cnes_domain.kernel.types"
_SKIPPED_DIRS = frozenset({".venv", "node_modules", "__pycache__"})
_EXCLUDED_ROOTS = (("packages", "cnes_contracts"),)


@dataclass(frozen=True, slots=True)
class CodemodConfig:
    mapping: Mapping[str, str] = field(default_factory=lambda: dict(DEFAULT_MAP))
    module: str = DEFAULT_MODULE
    wrap_literals: bool = False


class NewTypeAnnotationCommand(VisitorBasedCodemodCommand):
    DESCRIPTION = "Troca anotações str por NewType de domínio pelo nome do símbolo."

    def __init__(self, context: CodemodContext, config: CodemodConfig) -> None:
        super().__init__(context)
        self._config = config

    def leave_Param(self, original_node: cst.Param, updated_node: cst.Param) -> cst.Param:
        annotation = self._retyped(updated_node.name.value, updated_node.annotation)
        return updated_node.with_changes(annotation=annotation)

    def leave_AnnAssign(
        self, original_node: cst.AnnAssign, updated_node: cst.AnnAssign
    ) -> cst.AnnAssign:
        name = _target_name(updated_node.target)
        annotation = self._retyped(name, updated_node.annotation)
        updated = updated_node.with_changes(annotation=annotation)
        if updated.value is None:
            return updated
        return updated.with_changes(value=self._wrapped(name, updated.value))

    def leave_FunctionDef(
        self, original_node: cst.FunctionDef, updated_node: cst.FunctionDef
    ) -> cst.FunctionDef:
        returns = self._retyped(updated_node.name.value, updated_node.returns)
        return updated_node.with_changes(returns=returns)

    def leave_Arg(self, original_node: cst.Arg, updated_node: cst.Arg) -> cst.Arg:
        if updated_node.keyword is None:
            return updated_node
        value = self._wrapped(updated_node.keyword.value, updated_node.value)
        return updated_node.with_changes(value=value)

    def leave_Assign(self, original_node: cst.Assign, updated_node: cst.Assign) -> cst.Assign:
        if len(updated_node.targets) != 1:
            return updated_node
        name = _target_name(updated_node.targets[0].target)
        return updated_node.with_changes(value=self._wrapped(name, updated_node.value))

    def _retyped(
        self, name: str | None, annotation: cst.Annotation | None
    ) -> cst.Annotation | None:
        type_name = self._config.mapping.get(name) if name else None
        if type_name is None or annotation is None:
            return annotation
        expr = _replace_str(annotation.annotation, type_name)
        if expr is annotation.annotation:
            return annotation
        self._require_import(type_name)
        return annotation.with_changes(annotation=expr)

    def _wrapped(self, name: str | None, value: cst.BaseExpression) -> cst.BaseExpression:
        type_name = self._config.mapping.get(name) if name else None
        if not self._config.wrap_literals or type_name is None:
            return value
        if not is_string_expr(value):
            return value
        self._require_import(type_name)
        return cst.Call(func=cst.Name(type_name), args=[cst.Arg(value=value)])

    def _require_import(self, type_name: str) -> None:
        AddImportsVisitor.add_needed_import(self.context, self._config.module, type_name)


def _target_name(target: cst.BaseExpression) -> str | None:
    if isinstance(target, cst.Name):
        return target.value
    if isinstance(target, cst.Attribute):
        return target.attr.value
    return None


def _is_name(expr: cst.BaseExpression, value: str) -> bool:
    return isinstance(expr, cst.Name) and expr.value == value


def _replace_str(expr: cst.BaseExpression, type_name: str) -> cst.BaseExpression:
    if isinstance(expr, cst.Name) and expr.value == "str":
        return expr.with_changes(value=type_name)
    if not isinstance(expr, cst.BinaryOperation) or not isinstance(expr.operator, cst.BitOr):
        return expr
    if _is_name(expr.left, "str") and _is_name(expr.right, "None"):
        return expr.with_changes(left=_replace_str(expr.left, type_name))
    if _is_name(expr.left, "None") and _is_name(expr.right, "str"):
        return expr.with_changes(right=_replace_str(expr.right, type_name))
    return expr


def transform_source(source: str, config: CodemodConfig) -> str:
    """Aplica o codemod a um módulo.

    Returns:
        Código reescrito; idêntico à entrada quando nada casa com o mapa.
    """
    command = NewTypeAnnotationCommand(CodemodContext(), config)
    return command.transform_module(cst.parse_module(source)).code


def _parse_map(parser: argparse.ArgumentParser, entries: Sequence[str]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for entry in entries:
        name, sep, type_name = entry.partition("=")
        if not sep or not name.isidentifier() or not type_name.isidentifier():
            parser.error(f"map_invalid entry={entry!r}")
        mapping[name] = type_name
    return mapping or dict(DEFAULT_MAP)


def _excluded(candidate: Path) -> bool:
    pairs = set(pairwise(candidate.absolute().parts))
    return bool(_SKIPPED_DIRS.intersection(candidate.parts)) or any(
        root in pairs for root in _EXCLUDED_ROOTS
    )


def _python_files(paths: Sequence[Path]) -> Iterator[Path]:
    for path in paths:
        candidates = sorted(path.rglob("*.py")) if path.is_dir() else [path]
        for candidate in candidates:
            if candidate.suffix == ".py" and not _excluded(candidate):
                yield candidate


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="+", type=Path)
    parser.add_argument("--map", action="append", default=[], metavar="NOME=TIPO")
    parser.add_argument("--module", default=DEFAULT_MODULE)
    parser.add_argument("--wrap-literals", action="store_true")
    parser.add_argument("--pyright-json", type=Path, metavar="RELATORIO")
    parser.add_argument("--check", action="store_true")
    return parser


def _load_sites(report: Path | None, mapping: Mapping[str, str]) -> dict[str, list[LiteralSite]]:
    if report is None:
        return {}
    data = json.loads(report.read_text(encoding="utf-8"))
    return sites_from_pyright(data, frozenset(mapping.values()))


def _rewrite(source: str, config: CodemodConfig, sites: Sequence[LiteralSite]) -> str:
    return transform_source(wrap_sites(source, sites, config.module), config)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI: reescreve arquivos; com `--check` só reporta.

    Returns:
        1 se `--check` encontrou arquivo pendente; senão 0.
    """
    parser = _parser()
    args = parser.parse_args(argv)
    mapping = _parse_map(parser, args.map)
    sites = _load_sites(args.pyright_json, mapping)
    pending = 0
    for path in _python_files(args.paths):
        in_tests = "tests" in path.parts
        wrap = in_tests and args.wrap_literals
        config = CodemodConfig(mapping=mapping, module=args.module, wrap_literals=wrap)
        file_sites = sites.get(str(path.resolve()), []) if in_tests else []
        source = path.read_text(encoding="utf-8")
        updated = _rewrite(source, config, file_sites)
        if updated == source:
            continue
        pending += 1
        logger.info("codemod_file path=%s check=%s", path, args.check)
        if not args.check:
            path.write_text(updated, encoding="utf-8")
    logger.info("codemod_done changed=%d check=%s", pending, args.check)
    return 1 if args.check and pending else 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    sys.exit(main())
