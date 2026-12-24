"""Ports do inbox de webhooks, da recuperação e do gateway Stripe."""

from datetime import datetime
from typing import Protocol, runtime_checkable

from cnes_domain.billing.core import (
    CheckoutCommand,
    CreateStripeCustomerCommand,
    HostedSession,
    InboxClaim,
    PortalCommand,
    ReadConsistency,
    StripeBillingState,
    StripeCustomer,
    StripeStateRequest,
)
from cnes_domain.billing.inbox.events import (
    InboxAcceptResult,
    InboxProcessingState,
    InboxRecoveryRecord,
    StripeEvent,
    StripeEventListRequest,
    StripeEventPage,
    StripeRecoveryCursor,
)


@runtime_checkable
class StripeGatewayPort(Protocol):
    def create_customer(self, command: CreateStripeCustomerCommand) -> StripeCustomer: ...
    def create_checkout(self, command: CheckoutCommand) -> HostedSession: ...
    def create_portal(self, command: PortalCommand) -> HostedSession: ...
    def get_current_state(self, request: StripeStateRequest) -> StripeBillingState: ...
    def list_events(self, request: StripeEventListRequest) -> StripeEventPage: ...


@runtime_checkable
class RecoveryCursorPort(Protocol):
    def load(self, consistency: ReadConsistency) -> StripeRecoveryCursor | None: ...
    def start(self, cursor: StripeRecoveryCursor) -> bool: ...
    def advance(
        self,
        expected: StripeRecoveryCursor,
        replacement: StripeRecoveryCursor,
    ) -> bool: ...
    def complete(self, expected: StripeRecoveryCursor, completed_at: datetime) -> bool: ...


@runtime_checkable
class WebhookInboxPort(Protocol):
    def accept(self, event: StripeEvent) -> InboxAcceptResult: ...
    def claim(self, event_id: str, now: datetime) -> InboxClaim: ...
    def mark_processed(self, claim: InboxClaim, entitlement_version: int) -> None: ...
    def mark_failed(self, claim: InboxClaim, error_code: str, retryable: bool) -> None: ...
    def get_state(
        self,
        event_id: str,
        consistency: ReadConsistency,
    ) -> InboxProcessingState | None: ...
    def get_recovery_record(
        self,
        event_id: str,
        consistency: ReadConsistency,
    ) -> InboxRecoveryRecord | None: ...
    def list_recoverable(self, now: datetime, limit: int) -> tuple[StripeEvent, ...]: ...
