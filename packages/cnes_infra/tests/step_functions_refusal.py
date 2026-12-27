"""Fronteira Step Functions que recusa o primeiro StartExecution sem criar execução."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError

if TYPE_CHECKING:
    from collections.abc import Callable

STATE_MACHINE_ARN = "arn:aws:states:us-east-2:123456789012:stateMachine:prod"
START_REFUSALS = ("AccessDeniedException", "StateMachineDoesNotExist", "ExecutionLimitExceeded")


class RefusedOnceClient:
    """Recusa os primeiros `refusals` inícios; `retries` conta os reenvios do boto3 antes disso.

    `while_sending` roda com o envio em voo; `failing_probes` conta as consultas que falham.
    """

    def __init__(self, code: str, retries: int = 0) -> None:
        self.starts: list[str] = []
        self.while_sending: Callable[[], object] | None = None
        self.failing_probes = 0
        self.refusals = 1
        self._code = code
        self._retries = retries
        self._executions: dict[str, dict[str, Any]] = {}

    def start_execution(self, **kwargs: str) -> dict[str, Any]:
        self.starts.append(kwargs["name"])
        if len(self.starts) <= self.refusals:
            if self.while_sending is not None:
                self.while_sending()
            metadata = {"HTTPStatusCode": 400, "RetryAttempts": self._retries}
            response: Any = {"Error": {"Code": self._code}, "ResponseMetadata": metadata}
            raise ClientError(response, "StartExecution")
        arn = STATE_MACHINE_ARN.replace("stateMachine", "execution") + f":{kwargs['name']}"
        self._executions[arn] = {
            "executionArn": arn,
            "status": "RUNNING",
            "input": kwargs["input"],
        }
        return {"executionArn": arn}

    def describe_execution(self, **kwargs: str) -> dict[str, Any]:
        if self.failing_probes > 0:
            self.failing_probes -= 1
            raise ClientError({"Error": {"Code": "ThrottlingException"}}, "DescribeExecution")
        arn = kwargs["executionArn"]
        if arn not in self._executions:
            raise ClientError({"Error": {"Code": "ExecutionDoesNotExist"}}, "DescribeExecution")
        return self._executions[arn]
