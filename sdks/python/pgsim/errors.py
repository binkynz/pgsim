"""Typed exception hierarchy for the ``pgsim`` Python SDK."""

from __future__ import annotations

from typing import Literal, TypeAlias

ControlRpcStatusCode: TypeAlias = Literal["error", "unexpected_status"]

__all__ = [
    "ControlRpcError",
    "ControlRpcStatusCode",
    "PgsimError",
    "ProtocolMismatchError",
    "SidecarError",
    "SidecarProtocolError",
    "SidecarStartupError",
    "SidecarStateError",
]


class PgsimError(RuntimeError):
    """Base error for all ``pgsim`` SDK failures.

    Subclasses :class:`RuntimeError` so existing callers catching ``RuntimeError``
    continue to work.
    """


class ProtocolMismatchError(PgsimError):
    """Raised when the server reports an incompatible Control RPC ``protocol_version``."""

    def __init__(
        self,
        message: str | None = None,
        *,
        server_version: int,
        expected_version: int,
    ) -> None:
        detail = (
            message
            if message is not None
            else (
                f"protocol_version mismatch: server={server_version}, "
                f"expected={expected_version}"
            )
        )
        super().__init__(detail)
        self.message = detail
        self.server_version = server_version
        self.expected_version = expected_version


class ControlRpcError(PgsimError):
    """Raised when the Control RPC server returns an error or the wire stream is invalid."""

    def __init__(
        self,
        message: str,
        *,
        status_code: ControlRpcStatusCode | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


class SidecarError(PgsimError):
    """Base error for ``pgsim`` sidecar subprocess failures."""

    def __init__(self, message: str, *, stderr: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.stderr = stderr


class SidecarStartupError(SidecarError):
    """Raised when a sidecar subprocess fails to start or emits an error before ready."""


class SidecarProtocolError(SidecarError):
    """Raised when a sidecar subprocess emits malformed or invalid NDJSON output."""


class SidecarStateError(SidecarError):
    """Raised when an operation is invalid for the current sidecar lifecycle state."""
