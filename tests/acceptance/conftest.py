"""Fixtures de emulador da suíte AWS-014 reaproveitadas pela aceitação MIG-015."""

from tests.integration.aws.conftest import (
    aws_resources,
    aws_runtime,
    emulator_endpoints,
    serving_client,
    state_machines,
)

__all__ = [
    "aws_resources",
    "aws_runtime",
    "emulator_endpoints",
    "serving_client",
    "state_machines",
]
