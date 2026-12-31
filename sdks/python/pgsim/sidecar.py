"""Public re-export facade for ``pgsim proxy`` and ``pgsim replay`` sidecar managers."""

from __future__ import annotations

from ._protocol import (
    CompletedEvent,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    ErrorEvent,
    MAX_STDERR_TAIL_BYTES,
    ReadyEvent,
)
from ._sidecar_async import AsyncProxySidecar
from ._sidecar_common import ProxyMode, ReplayMode, SidecarConfig, SidecarMode
from ._sidecar_sync import ProxySidecar
from .types import AttributionMode, DivergenceMode, FaultPolicy, UpstreamTlsMode

__all__ = [
    "AsyncProxySidecar",
    "AttributionMode",
    "CompletedEvent",
    "DEFAULT_SHUTDOWN_TIMEOUT_SECONDS",
    "DEFAULT_STARTUP_TIMEOUT_SECONDS",
    "DivergenceMode",
    "ErrorEvent",
    "FaultPolicy",
    "MAX_STDERR_TAIL_BYTES",
    "ProxyMode",
    "ProxySidecar",
    "ReadyEvent",
    "ReplayMode",
    "SidecarConfig",
    "SidecarMode",
    "UpstreamTlsMode",
]
