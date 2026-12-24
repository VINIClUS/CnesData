"""Fachada de cnes_infra.billing.stripe."""

from cnes_infra.billing.stripe.composition import (
    BillingStorage,
    SessionProtocol,
    StripeBillingComponents,
    StripeRuntimeSettings,
    build_secret_provider,
    build_stripe_billing,
    build_webhook_recovery,
)
from cnes_infra.billing.stripe.enforcement import (
    AccessLossEnforcerPort,
    ShadowAccessLossEnforcer,
    select_access_loss_enforcer,
)
from cnes_infra.billing.stripe.projector import ProjectorDependencies
from cnes_infra.billing.stripe.reconciliation import BillingReconciler, ReconciliationDependencies
from cnes_infra.billing.stripe.secrets_manager import SecretProviderError

__all__ = (
    "AccessLossEnforcerPort",
    "BillingReconciler",
    "BillingStorage",
    "ProjectorDependencies",
    "ReconciliationDependencies",
    "SecretProviderError",
    "SessionProtocol",
    "ShadowAccessLossEnforcer",
    "StripeBillingComponents",
    "StripeRuntimeSettings",
    "build_secret_provider",
    "build_stripe_billing",
    "build_webhook_recovery",
    "select_access_loss_enforcer",
)
