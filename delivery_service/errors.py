"""Domain and API errors."""
from __future__ import annotations


class DeliveryError(Exception):
    status = 400
    code = "delivery_error"

    def __init__(self, message: str, *, details: dict | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class ValidationError(DeliveryError):
    status = 422
    code = "validation_error"


class NotFoundError(DeliveryError):
    status = 404
    code = "not_found"


class ConflictError(DeliveryError):
    status = 409
    code = "conflict"


class StateConflictError(DeliveryError):
    """The requested transition is incompatible with current state."""

    status = 409
    code = "state_conflict"


class ExchangeUnavailable(DeliveryError):
    status = 503
    code = "exchange_unavailable"
