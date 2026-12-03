from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any


class Engine(str, Enum):
    CLAUDE_CODE = "claude_code"
    CODEX = "codex"


class RunKind(str, Enum):
    PROMPT = "prompt"
    RESUME = "resume"


class RunStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    INTERRUPTED = "interrupted"
    FAILED = "failed"
    CANCELLED = "cancelled"
    EXECUTION_UNKNOWN = "execution_unknown"
    EXECUTION_LOST = "execution_lost"


class InterruptStatus(str, Enum):
    OPEN = "open"
    RESOLVED = "resolved"
    CANCELLED = "cancelled"
    EXPIRED = "expired"
    INVALIDATED = "invalidated"


class ExecutionSessionStatus(str, Enum):
    STARTING = "starting"
    ACTIVE = "active"
    STOPPED = "stopped"
    FAILED = "failed"


class Capability(str, Enum):
    STREAMING = "STREAMING"
    CANCELLATION = "CANCELLATION"
    SNAPSHOT_RESUME = "SNAPSHOT_RESUME"


@dataclass(frozen=True)
class CredentialLease:
    provider_ref: str
    endpoint: str
    token: str
    expires_at: datetime


@dataclass(frozen=True)
class SessionSpec:
    thread_id: str
    user_id: str
    engine: Engine
    workspace_path: str
    home_path: str
    pvc_name: str
    model: str | None
    lease: CredentialLease | None
    native_session_ref: str | None = None
    generation: str = "1"
    execution_token: str = ""


@dataclass(frozen=True)
class ExecutionSession:
    id: str
    backend_ref: str
    native_session_ref: str | None
    runner_url: str
    runner_token: str | None
    spec: SessionSpec


@dataclass(frozen=True)
class StartRunCommand:
    run_id: str
    prompt: str
    native_session_ref: str | None = None


@dataclass(frozen=True)
class ApprovalDecision:
    interrupt_id: str
    status: str
    approved: bool | None = None
    message: str | None = None


@dataclass(frozen=True)
class EngineEvent:
    kind: str
    payload: dict[str, Any] = field(default_factory=dict)


# Public alias for the native Harness contract; the existing event shape is shared.
HarnessEvent = EngineEvent


@dataclass(frozen=True)
class StoredEvent:
    seq: int
    thread_id: str
    run_id: str
    type: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class Thread:
    id: str
    user_id: str
    workspace_id: str
    engine: Engine
    model: str | None


@dataclass(frozen=True)
class Run:
    id: str
    thread_id: str
    status: RunStatus
    request_hash: str
    error_code: str | None = None
    started_at: datetime | None = None
    generation: int = 1
    execution_token: str | None = None
    native_session_ref: str | None = None
    kind: RunKind = RunKind.PROMPT


@dataclass(frozen=True)
class InterruptRecord:
    id: str
    thread_id: str
    origin_run_id: str
    tool_call_id: str
    engine_ref: str
    request: dict[str, Any]
    response: dict[str, Any] | None
    status: InterruptStatus
    expires_at: datetime
    resolution_run_id: str | None = None


class TurnKind(str, Enum):
    PROMPT = "prompt"
    CONTINUE = "continue"


CONTINUATION_PROMPT = "Continue from the committed session state and committed tool results."


@dataclass(frozen=True)
class TurnCommand:
    session_id: str
    turn_id: str
    kind: TurnKind
    prompt: str = ""
    native_session_ref: str | None = None
    generation: int = 0
    execution_token: str = ""


@dataclass(frozen=True)
class HarnessContext:
    tenant_id: str
    session_id: str
    engine: Engine
    model: str | None
    workspace_path: str
    home_path: str
    pvc_name: str
    native_session_ref: str | None
    generation: int
    execution_token: str


@dataclass(frozen=True)
class ToolCall:
    id: str
    session_id: str
    turn_id: str
    name: str
    input: dict[str, Any]
    idempotency_key: str
    mutating: bool


@dataclass(frozen=True)
class ToolResult:
    content: dict[str, Any]
    is_error: bool = False


@dataclass(frozen=True)
class ToolCallRecord:
    call: ToolCall
    status: str
    result: ToolResult | None
    generation: int
    execution_token: str


@dataclass(frozen=True)
class RecoveryBoundary:
    run_id: str
    generation: int
    execution_token: str | None
    native_session_ref: str | None


@dataclass(frozen=True)
class WorkspaceLease:
    user_id: str
    workspace_id: str
    pvc_name: str
    generation: int
    execution_token: str
    workspace_path: str = "/workspaces/default"


@dataclass(frozen=True)
class SandboxHandle:
    id: str
    endpoint: str
    token: str
    workspace_lease: WorkspaceLease
