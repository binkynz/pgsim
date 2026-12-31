"""Zero-dependency Python SDK for pgsim deterministic PostgreSQL simulation."""

from .binary import resolve_binary
from .errors import (
    ControlRpcError,
    PgsimError,
    ProtocolMismatchError,
    SidecarError,
    SidecarProtocolError,
    SidecarStartupError,
    SidecarStateError,
)
from .harness import AsyncHarness, Harness
from .rpc import AsyncControlRpcClient, ControlRpcClient
from .runner import (
    ChoiceDecision,
    EvolutionInput,
    ExploreResult,
    FuzzResult,
    NextCommands,
    PreemptionPoint,
    ScheduledFault,
    ShrinkResult,
    ShrunkSummary,
    SweepResult,
    TriggeredFault,
    explore,
    fuzz,
    shrink,
    sweep,
)
from .sidecar import AsyncProxySidecar, ProxySidecar
from .worker import AsyncWorker, Worker

__all__ = [
    "AsyncControlRpcClient",
    "AsyncHarness",
    "AsyncProxySidecar",
    "AsyncWorker",
    "ChoiceDecision",
    "ControlRpcClient",
    "ControlRpcError",
    "EvolutionInput",
    "ExploreResult",
    "FuzzResult",
    "Harness",
    "NextCommands",
    "PgsimError",
    "PreemptionPoint",
    "ProtocolMismatchError",
    "ProxySidecar",
    "ScheduledFault",
    "ShrinkResult",
    "ShrunkSummary",
    "SidecarError",
    "SidecarProtocolError",
    "SidecarStartupError",
    "SidecarStateError",
    "SweepResult",
    "TriggeredFault",
    "Worker",
    "explore",
    "fuzz",
    "resolve_binary",
    "shrink",
    "sweep",
]
