"""Toda chamada AWS das rotas de produção está no fixture que trava a policy da API."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from apps.central_api.tests.iam_route_trace import (
    FIXTURE,
    recorded_api,
    render,
    route_calls,
    run_routes,
)

if TYPE_CHECKING:
    from pathlib import Path


def test_chamadas_aws_das_rotas_de_producao_batem_com_o_fixture_da_policy(
    session_root_ca: tuple[Path, Path],
) -> None:
    with recorded_api(session_root_ca) as (client, recorder):
        run_routes(client, recorder)

    rendered = render(route_calls(recorder))
    if os.environ.get("UPDATE_API_ROUTE_CALLS") == "1":
        FIXTURE.write_text(rendered, encoding="utf-8")

    assert rendered == FIXTURE.read_text(encoding="utf-8")
