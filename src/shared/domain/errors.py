from __future__ import annotations


class DomainError(Exception):
    """Base for all domain-layer errors."""


class InvalidEvent(DomainError):
    """Raised when a payload cannot be turned into a valid RawEvent"""

    def __init__(self, field: str, reason: str) -> None:
        super().__init__(f"invalid event [{field}]: {reason}")
        self.field = field
        self.reason = reason


class RepositoryError(DomainError):
    """Raised when an outbound adapter fails for non-domain reasons"""
