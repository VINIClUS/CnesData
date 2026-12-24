"""Posse de um evento do inbox, gravada na mesma transação do snapshot."""

from dataclasses import dataclass

from cnes_domain.billing.core.validation import optional_id, require_bool, require_id


def _is_positive_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


@dataclass(frozen=True, slots=True)
class InboxClaim:
    event_id: str
    event_type: str
    customer_id: str
    subscription_id: str | None
    attempt: int | None
    acquired: bool

    def __post_init__(self) -> None:
        require_id(self.event_id, "event_id")
        require_id(self.event_type, "event_type")
        require_id(self.customer_id, "customer_id")
        optional_id(self.subscription_id, "subscription_id")
        require_bool(self.acquired, "claim_acquired_not_bool")
        consistent = _is_positive_int(self.attempt) if self.acquired else self.attempt is None
        if not consistent:
            raise ValueError("reason=claim_attempt_mismatch")
