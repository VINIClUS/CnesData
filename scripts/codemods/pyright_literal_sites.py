"""Envolve no NewType só os literais que o pyright aponta como não atribuíveis a ele."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import libcst as cst
from libcst.codemod import CodemodContext, VisitorBasedCodemodCommand
from libcst.codemod.visitors import AddImportsVisitor
from libcst.metadata import PositionProvider

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from libcst.metadata import CodeRange

_MESSAGE = re.compile(
    r"^(?:Argument of type|Expression of type|Type) "
    r'"(?P<source>Literal\[[\'"].*?\]|LiteralString)" .*?type "(?P<target>\w+)(?: \| None)?"'
)
_LITERAL_NODES = (
    cst.SimpleString,
    cst.ConcatenatedString,
    cst.FormattedString,
    cst.BinaryOperation,
)


@dataclass(frozen=True, slots=True)
class LiteralSite:
    line: int
    column: int
    end_line: int
    end_column: int
    type_name: str


def sites_from_pyright(
    report: Mapping[str, Any], type_names: frozenset[str]
) -> dict[str, list[LiteralSite]]:
    """Extrai do `pyright --outputjson` os literais de string recusados por um tipo do mapa.

    Returns:
        Sítios por arquivo absoluto; linha 1-based, coluna 0-based como no LibCST.
    """
    sites: dict[str, list[LiteralSite]] = {}
    for diag in report.get("generalDiagnostics", []):
        match = _MESSAGE.match(str(diag["message"]).splitlines()[0])
        if match is None or match["target"] not in type_names:
            continue
        start, end = diag["range"]["start"], diag["range"]["end"]
        site = LiteralSite(
            start["line"] + 1,
            start["character"],
            end["line"] + 1,
            end["character"],
            match["target"],
        )
        sites.setdefault(diag["file"], []).append(site)
    return sites


class LiteralSiteCommand(VisitorBasedCodemodCommand):
    DESCRIPTION = "Envolve no NewType os literais apontados pelo pyright."
    METADATA_DEPENDENCIES = (PositionProvider,)

    def __init__(self, context: CodemodContext, sites: Sequence[LiteralSite], module: str) -> None:
        super().__init__(context)
        self._targets = {
            (site.line, site.column, site.end_line, site.end_column): site.type_name
            for site in sites
        }
        self._module = module
        self._constants: dict[str, str] = {}

    def on_leave(self, original_node: cst.CSTNode, updated_node: cst.CSTNode) -> Any:
        if isinstance(updated_node, cst.Module):
            return self._wrap_constants(updated_node)
        if not isinstance(original_node, (*_LITERAL_NODES, cst.Name)):
            return updated_node
        type_name = self._targets.get(self._key(original_node))
        if type_name is None or not isinstance(updated_node, cst.BaseExpression):
            return updated_node
        if isinstance(original_node, cst.Name):
            self._constants[original_node.value] = type_name
            return updated_node
        return self._wrap(updated_node, type_name)

    def _key(self, node: cst.CSTNode) -> tuple[int, int, int, int]:
        position = cast("CodeRange", self.get_metadata(PositionProvider, node))
        start, end = position.start, position.end
        return (start.line, start.column, end.line, end.column)

    def _wrap(self, value: cst.BaseExpression, type_name: str) -> cst.Call:
        AddImportsVisitor.add_needed_import(self.context, self._module, type_name)
        return cst.Call(func=cst.Name(type_name), args=[cst.Arg(value=value)])

    def _wrap_constants(self, module: cst.Module) -> cst.Module:
        if not self._constants:
            return module
        return module.with_changes(body=[self._wrap_constant(stmt) for stmt in module.body])

    def _wrap_constant(
        self, statement: cst.SimpleStatementLine | cst.BaseCompoundStatement
    ) -> cst.SimpleStatementLine | cst.BaseCompoundStatement:
        if not isinstance(statement, cst.SimpleStatementLine) or len(statement.body) != 1:
            return statement
        assign = statement.body[0]
        if not isinstance(assign, cst.Assign) or len(assign.targets) != 1:
            return statement
        target = assign.targets[0].target
        type_name = self._constants.get(target.value) if isinstance(target, cst.Name) else None
        if type_name is None or not is_string_expr(assign.value):
            return statement
        wrapped = assign.with_changes(value=self._wrap(assign.value, type_name))
        return statement.with_changes(body=[wrapped])


def is_string_expr(node: cst.CSTNode) -> bool:
    """Returns: True para literal de string ou operação binária com literal de string."""
    if isinstance(node, (cst.SimpleString, cst.ConcatenatedString, cst.FormattedString)):
        return True
    if isinstance(node, cst.BinaryOperation):
        return is_string_expr(node.left) or is_string_expr(node.right)
    return False


def wrap_sites(source: str, sites: Sequence[LiteralSite], module: str) -> str:
    """Envolve os literais nos sítios exatos; sítio sem literal correspondente é ignorado.

    Returns:
        Código reescrito; idêntico à entrada sem sítios correspondentes.
    """
    if not sites:
        return source
    command = LiteralSiteCommand(CodemodContext(), sites, module)
    return command.transform_module(cst.parse_module(source)).code
