"""Billing ports: projection, catalog, quota, secrets, audit, metrics and clock."""

from collections.abc import Callable
from datetime import datetime
from typing import Protocol, runtime_checkable

from cnes_domain.billing.core.claims import InboxClaim
from cnes_domain.billing.core.commands import (
    AttachStripeCustomerCommand,
    CapacityReservationCommand,
    ConsumeCapacityCommand,
    ConsumeReservationCommand,
    CreateBillingAccountCommand,
    PendingCheckout,
    ReleaseCapacityCommand,
    ReleasePendingCheckoutCommand,
    ReleaseReservationCommand,
    ReserveAnalyticsCommand,
    ReservePendingCheckoutCommand,
    ReserveRunCommand,
    SnapshotWrite,
    TransferOwnerCommand,
)
from cnes_domain.billing.core.models import (
    AnalyticsAuthorization,
    BillingAccount,
    BillingAccountPage,
    BillingAccountTenantLink,
    BillingAuditEvent,
    BillingMetric,
    CapacityReservation,
    EntitlementSnapshot,
    PlanVersion,
    QuotaReservation,
    ReadConsistency,
    RunAuthorization,
)
from cnes_domain.kernel import TenantId

ClockPort = Callable[[], datetime]


@runtime_checkable
class EntitlementProjectionPort(Protocol):
    def get_snapshot(
        self,
        billing_account_id: str,
        consistency: ReadConsistency,
    ) -> EntitlementSnapshot | None: ...
    def compare_and_set_snapshot(self, command: SnapshotWrite) -> bool: ...
    def commit_claimed_snapshot(self, claim: InboxClaim, command: SnapshotWrite) -> bool: ...
    def complete_claim_unchanged(
        self,
        claim: InboxClaim,
        billing_account_id: str,
        expected_version: int,
    ) -> bool: ...


@runtime_checkable
class BillingCatalogPort(Protocol):
    def create_account(self, command: CreateBillingAccountCommand) -> BillingAccount: ...
    def get_account(self, billing_account_id: str) -> BillingAccount | None: ...
    def get_account_by_customer(self, stripe_customer_id: str) -> BillingAccount | None: ...
    def list_stripe_accounts(self, limit: int, cursor: str | None) -> BillingAccountPage: ...
    def get_tenant_link(
        self,
        billing_account_id: str,
        tenant_id: TenantId,
        consistency: ReadConsistency,
    ) -> BillingAccountTenantLink | None: ...
    def get_tenant_account(
        self,
        tenant_id: TenantId,
        consistency: ReadConsistency,
    ) -> BillingAccountTenantLink | None: ...
    def attach_customer(self, command: AttachStripeCustomerCommand) -> BillingAccount: ...
    def transfer_owner(self, command: TransferOwnerCommand) -> BillingAccount: ...
    def publish_plan(self, plan: PlanVersion) -> PlanVersion: ...
    def get_plan(self, plan_version_id: str) -> PlanVersion | None: ...
    def get_plan_by_price(self, stripe_price_id: str) -> PlanVersion | None: ...
    def reserve_pending_checkout(
        self,
        command: ReservePendingCheckoutCommand,
    ) -> PendingCheckout: ...
    def release_pending_checkout(self, command: ReleasePendingCheckoutCommand) -> bool: ...


@runtime_checkable
class QuotaReservationPort(Protocol):
    def reserve_and_create_run(self, command: ReserveRunCommand) -> RunAuthorization: ...
    def reserve_analytics(self, command: ReserveAnalyticsCommand) -> AnalyticsAuthorization: ...
    def reserve_capacity(self, command: CapacityReservationCommand) -> CapacityReservation: ...
    def consume_capacity(self, command: ConsumeCapacityCommand) -> CapacityReservation: ...
    def release_capacity(self, command: ReleaseCapacityCommand) -> CapacityReservation: ...
    def consume(self, command: ConsumeReservationCommand) -> QuotaReservation: ...
    def release(self, command: ReleaseReservationCommand) -> QuotaReservation: ...


@runtime_checkable
class SecretProviderPort(Protocol):
    def get_secret(self, secret_arn: str) -> str: ...


@runtime_checkable
class BillingAuditPort(Protocol):
    def append(self, event: BillingAuditEvent) -> None: ...


@runtime_checkable
class BillingMetricsPort(Protocol):
    def emit(self, metric: BillingMetric) -> None: ...
