from __future__ import annotations
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any

from agui_harness.domain import (
    Engine,
    RunKind,
    RunStatus,
    Thread,
    Run,
    StoredEvent,
    ExecutionSession,
    CredentialLease,
    InterruptStatus,
    InterruptRecord,
    ExecutionSessionStatus,
)


class StateStore(ABC):
    @abstractmethod
    async def migrate(self) -> None:
        """Create or update database schema."""
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close database connections."""
        pass

    @abstractmethod
    async def create_thread(
        self, thread_id: str, user_id: str, workspace_id: str, engine: Engine, model: str | None
    ) -> Thread:
        """Create a new thread."""
        pass

    @abstractmethod
    async def get_thread(self, thread_id: str) -> Thread | None:
        """Get a thread by ID."""
        pass

    @abstractmethod
    async def create_run(
        self, run_id: str, thread_id: str, kind: RunKind, request_hash: str
    ) -> Run:
        """Create a new run. Raises HarnessError(409) if run_id exists with different hash."""
        pass

    @abstractmethod
    async def get_run(self, run_id: str) -> Run | None:
        """Get a run by ID."""
        pass

    @abstractmethod
    async def set_run_status(
        self, run_id: str, status: RunStatus, error_code: str | None = None
    ) -> Run:
        """Update run status."""
        pass

    @abstractmethod
    async def count_active_runs(self, user_id: str) -> int:
        """Count QUEUED/RUNNING runs for a user."""
        pass

    @abstractmethod
    async def append_event(self, run: Run, event_type: str, payload: dict[str, Any]) -> StoredEvent:
        """Append an ordered event to a thread."""
        pass

    @abstractmethod
    async def list_events(
        self, thread_id: str, after: int = 0, run_id: str | None = None, limit: int = 1000
    ) -> list[StoredEvent]:
        """List events for a thread, ordered by sequence."""
        pass

    @abstractmethod
    async def create_execution_session(
        self,
        session_id: str,
        backend_ref: str,
        native_session_ref: str | None,
        runner_url: str,
        runner_token: str,
        thread_id: str,
        user_id: str,
        engine: Engine,
        workspace_path: str,
        home_path: str,
        pvc_name: str,
        model: str | None,
        lease: CredentialLease,
    ) -> ExecutionSession:
        """Create an execution session record."""
        pass

    @abstractmethod
    async def complete_execution_session(self, session_id: str, final_status: ExecutionSessionStatus) -> None:
        """Mark execution session as cleaned up with final status. Raises HarnessError(404) if not found."""
        pass

    @abstractmethod
    async def create_lease(
        self, lease_id: str, provider_ref: str, endpoint: str, expires_at: datetime, thread_id: str
    ) -> None:
        """Create a credential lease (never stores token)."""
        pass

    @abstractmethod
    async def revoke_lease(self, lease_id: str) -> None:
        """Revoke a credential lease. Raises HarnessError(404) if not found."""
        pass

    @abstractmethod
    async def active_leases(self) -> list[CredentialLease]:
        """List active leases (recovery-safe, tokens empty)."""
        pass

    @abstractmethod
    async def create_interrupt(
        self,
        interrupt_id: str,
        thread_id: str,
        origin_run_id: str,
        tool_call_id: str,
        engine_ref: str,
        request: dict[str, Any],
        ttl_seconds: int,
    ) -> InterruptRecord:
        """Create a new interrupt."""
        pass

    @abstractmethod
    async def open_interrupts(self, thread_id: str) -> list[InterruptRecord]:
        """Get all OPEN interrupts for a thread."""
        pass

    @abstractmethod
    async def get_interrupts(self, thread_id: str) -> list[InterruptRecord]:
        """Get all interrupts for a thread, regardless of status."""
        pass

    @abstractmethod
    async def resolve_interrupt(
        self,
        interrupt_id: str,
        resolution_run_id: str,
        status: InterruptStatus,
        response: dict[str, Any] | None,
    ) -> None:
        """Resolve an interrupt. Raises HarnessError(409) if not OPEN."""
        pass

    @abstractmethod
    async def expire_open_interrupts(self, now: datetime) -> list[InterruptRecord]:
        """Expire OPEN interrupts where expires_at <= now. Return affected records."""
        pass

    @abstractmethod
    async def invalidate_open_interrupts(self, thread_id: str) -> list[InterruptRecord]:
        """Invalidate all OPEN interrupts for a thread. Return affected records."""
        pass

    @abstractmethod
    async def invalidate_all_open_interrupts(self) -> list[InterruptRecord]:
        """Invalidate all OPEN interrupts across all threads. Return affected records."""
        pass

    @abstractmethod
    async def runs_in_status(self, statuses: list[RunStatus]) -> list[Run]:
        """Get all runs in the given statuses."""
        pass

    @abstractmethod
    async def active_execution_sessions(self) -> list[ExecutionSession]:
        """Get active (not cleaned up) execution sessions for restart recovery."""
        pass

    @abstractmethod
    async def active_execution_sessions_for_thread(self, thread_id: str) -> list[ExecutionSession]:
        """Get active execution sessions for a specific thread."""
        pass

    @abstractmethod
    async def active_leases_for_thread(self, thread_id: str) -> list[CredentialLease]:
        """Get active leases for a specific thread (best-effort association)."""
        pass

    @abstractmethod
    async def update_native_session_ref(self, session_id: str, native_session_ref: str) -> None:
        """Update the native session reference for an execution session."""
        pass
