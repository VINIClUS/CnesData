"""Classificação da falha do StartExecution com os reenvios reais do botocore."""

from __future__ import annotations

import json
from typing import Any

import boto3
import pytest
from botocore import UNSIGNED
from botocore.awsrequest import AWSResponse, HeadersDict
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectionClosedError, ReadTimeoutError

from cnes_domain.execution.ports import ExecutionStartRefused, StartRunExecution
from cnes_domain.kernel.types import TenantId
from cnes_infra.executor.step_functions import (
    ProcessorExecutionUnavailable,
    ProcessorStartRefused,
    StepFunctionsExecutor,
)
from packages.cnes_infra.tests.step_functions_refusal import START_REFUSALS, STATE_MACHINE_ARN

_URL = "https://states.us-east-2.amazonaws.com"
_REQUEST = StartRunExecution(
    tenant_id=TenantId("354130"),
    run_id="run-1",
    wave_id="0123456789abcdef",
    dispatch_id="fedcba9876543210",
    unit_ids=("unit-1",),
    max_concurrency=1,
)


class _Raw:
    def __init__(self, body: bytes) -> None:
        self._body = body

    def stream(self, *_args: object, **_kwargs: object) -> Any:
        yield self._body


def _http_error(code: str, status: int = 400) -> AWSResponse:
    headers: Any = HeadersDict({"content-type": "application/x-amz-json-1.0"})
    return AWSResponse(_URL, status, headers, _Raw(json.dumps({"__type": code}).encode()))


def _executor(monkeypatch: pytest.MonkeyPatch, *replies: object) -> StepFunctionsExecutor:
    monkeypatch.setattr("botocore.endpoint.time.sleep", lambda _seconds: None)
    client = boto3.client(
        "stepfunctions", region_name="us-east-2", config=Config(signature_version=UNSIGNED)
    )
    pending = iter(replies)

    def _reply(**_kwargs: object) -> object:
        reply = next(pending)
        if isinstance(reply, Exception):
            raise reply
        return reply

    client.meta.events.register("before-send.sfn.StartExecution", _reply)
    return StepFunctionsExecutor(client, STATE_MACHINE_ARN)


@pytest.mark.parametrize("code", START_REFUSALS)
def test_recusa_no_unico_envio_e_definitiva(monkeypatch: pytest.MonkeyPatch, code: str) -> None:
    executor = _executor(monkeypatch, _http_error(code))

    with pytest.raises(ProcessorStartRefused, match=code) as refused:
        executor.start(_REQUEST)

    assert isinstance(refused.value, ExecutionStartRefused)
    assert isinstance(refused.value, ProcessorExecutionUnavailable)


@pytest.mark.parametrize("code", START_REFUSALS)
@pytest.mark.parametrize(
    "lost",
    [
        ConnectionClosedError(endpoint_url=_URL),
        ReadTimeoutError(endpoint_url=_URL),
        _http_error("InternalFailure", 500),
        _http_error("ThrottlingException"),
    ],
    ids=["conexao", "timeout", "http_500", "throttling"],
)
def test_recusa_depois_de_reenvio_continua_ambigua(
    monkeypatch: pytest.MonkeyPatch, lost: object, code: str
) -> None:
    executor = _executor(monkeypatch, lost, _http_error(code))

    with pytest.raises(ProcessorExecutionUnavailable, match=code) as error:
        executor.start(_REQUEST)

    assert not isinstance(error.value, ExecutionStartRefused)


@pytest.mark.parametrize("code", ["ThrottlingException", "InternalFailure", "InvalidName"])
def test_codigo_fora_da_lista_nao_e_recusa(monkeypatch: pytest.MonkeyPatch, code: str) -> None:
    executor = _executor(monkeypatch, *(_http_error(code) for _ in range(5)))

    with pytest.raises(ProcessorExecutionUnavailable, match=code) as error:
        executor.start(_REQUEST)

    assert not isinstance(error.value, ExecutionStartRefused)


def test_timeout_nao_e_recusa(monkeypatch: pytest.MonkeyPatch) -> None:
    lost = (ReadTimeoutError(endpoint_url=_URL) for _ in range(5))
    executor = _executor(monkeypatch, *lost)

    with pytest.raises(ReadTimeoutError):
        executor.start(_REQUEST)


def test_recusa_sem_contagem_de_reenvios_continua_ambigua() -> None:
    class _Client:
        def start_execution(self, **_kwargs: str) -> None:
            raise ClientError({"Error": {"Code": "AccessDeniedException"}}, "StartExecution")

    client: Any = _Client()

    with pytest.raises(ProcessorExecutionUnavailable) as error:
        StepFunctionsExecutor(client, STATE_MACHINE_ARN).start(_REQUEST)

    assert not isinstance(error.value, ExecutionStartRefused)
