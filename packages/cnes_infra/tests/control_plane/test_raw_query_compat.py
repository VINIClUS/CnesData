from typing import Any

import pytest

from cnes_domain.control_plane.queries import (
    LatestSucceededJobQuery,
    RawIdentity,
    RawManifestChainQuery,
    WaitingRunsForDependencyQuery,
)
from cnes_domain.types import TenantId
from cnes_infra.control_plane.raw_query_compat import DeprecatedRawQueryMixin

_IDENTITY = RawIdentity(TenantId("354130"), "CNES", "ST", "2026-07")
_VALUES = ("354130", "CNES", "ST", "2026-07")
_FIELDS = ("tenant_id", "source_type", "file_subtype", "competencia")
_METHODS = (
    ("latest_succeeded_job", "query_latest_succeeded_job"),
    ("list_raw_manifest_chain", "query_raw_manifest_chain"),
    ("list_waiting_runs_for_dependency", "query_waiting_runs_for_dependency"),
)


class _Typed(DeprecatedRawQueryMixin):
    def query_latest_succeeded_job(self, query: Any) -> Any:
        return query

    def query_raw_manifest_chain(self, query: Any) -> Any:
        return query

    def query_waiting_runs_for_dependency(self, query: Any) -> Any:
        return query


def _arguments(legacy: str, form: str) -> tuple[tuple[str, ...], dict[str, Any]]:
    values, fields = _VALUES, _FIELDS
    if legacy == "latest_succeeded_job":
        values = (_VALUES[0], "agent-a", *_VALUES[1:])
        fields = (_FIELDS[0], "agent_id", *_FIELDS[1:])
    split = {"posicional": len(values), "nomeado": 0, "misto": 2}[form]
    return values[:split], dict(zip(fields[split:], values[split:], strict=True))


def _expected(legacy: str) -> Any:
    if legacy == "latest_succeeded_job":
        return LatestSucceededJobQuery(_IDENTITY, "agent-a")
    if legacy == "list_raw_manifest_chain":
        return RawManifestChainQuery(_IDENTITY)
    return WaitingRunsForDependencyQuery(_IDENTITY)


@pytest.mark.parametrize(("legacy", "typed"), _METHODS)
@pytest.mark.parametrize("form", ["posicional", "nomeado", "misto"])
def test_shim_traduz_chamada_legada_e_avisa_substituto(legacy: str, typed: str, form: str) -> None:
    args, kwargs = _arguments(legacy, form)

    with pytest.warns(DeprecationWarning, match="method=") as warnings:
        result = getattr(_Typed(), legacy)(*args, **kwargs)

    assert str(warnings[0].message) == f"method={legacy} replacement={typed}"
    assert result == _expected(legacy)


@pytest.mark.parametrize(("legacy", "typed"), _METHODS)
@pytest.mark.parametrize(
    "invalid",
    [
        (("x",) * 6, {}, "too_many_arguments=6"),
        ((), {"extra": "x"}, "unexpected_argument=extra"),
        (("354130",), {"tenant_id": "354130"}, "duplicate_argument=tenant_id"),
        (("354130",), {}, "missing_arguments="),
    ],
)
def test_shim_preserva_erros_de_argumento_e_emite_um_aviso(
    legacy: str, typed: str, invalid: tuple[tuple[str, ...], dict[str, str], str],
) -> None:
    args, kwargs, error = invalid

    with (
        pytest.warns(DeprecationWarning, match="method=") as warnings,
        pytest.raises(TypeError) as raised,
    ):
        getattr(_Typed(), legacy)(*args, **kwargs)

    assert str(raised.value).startswith(error)
    assert len(warnings) == 1
    assert str(warnings[0].message) == f"method={legacy} replacement={typed}"
