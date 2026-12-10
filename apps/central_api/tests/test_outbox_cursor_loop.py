"""Lifespan público aws não despacha o outbox da API."""

from typing import Any, cast
from unittest.mock import patch

from fastapi.testclient import TestClient

from apps.central_api.tests import test_aws_no_outbox as harness
from central_api import deps
from central_api.composition import build_runtime

_isolar_rede = harness._isolar_rede
aws = harness.aws
oidc = harness.oidc
scheduler = harness.scheduler


def test_lifespan_aws_nao_despacha_com_runtime_completo_isolado(
    aws: harness.AwsBoundary,
    oidc: harness.OidcBoundary,
    scheduler: harness.SchedulerProbe,
    caplog: Any,
) -> None:
    aws.deny_audit = False
    runtime = build_runtime("aws", aws.values, cast("Any", aws))
    aws.deny_audit = True
    aws.calls.clear()
    app = harness.observed_app(scheduler)
    with patch.object(deps, "build_runtime", return_value=runtime), TestClient(app) as client:
        assert client.portal is not None
        client.portal.call(scheduler.barrier)
        harness._check_routes(client, oidc)
        client.portal.call(scheduler.barrier)
    harness.assert_closed(oidc)
    harness.assert_quiet(aws, scheduler, caplog)
