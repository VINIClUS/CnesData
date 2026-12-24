"""Fachada de cnes_domain.pipeline."""

from cnes_domain.pipeline.circuit_breaker import CircuitBreaker, CircuitBreakerAberto

__all__ = (
    "CircuitBreaker",
    "CircuitBreakerAberto",
)
