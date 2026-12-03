from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from agui_harness.agui.events import AguiMapper
from agui_harness.agui.sse import EventStreamer
from agui_harness.config import Settings
from agui_harness.domain import (
    ApprovalDecision,
    CredentialLease,
    Engine,
    EngineEvent,
    ExecutionSession,
    ExecutionSessionStatus,
    Run,
    RunKind,
    RunStatus,
    SessionSpec,
    StartRunCommand,
    StoredEvent,
    Thread,
)
from agui_harness.errors import HarnessError
from agui_harness.ports.credentials import CredentialBroker
from agui_harness.ports.execution import ExecutionBackend
from agui_harness.ports.store import StateStore
from agui_harness.ports.workspace import WorkspaceProvider


class RunService:
    def __init__(
        self,
        store: StateStore,
        execution: ExecutionBackend,
        credentials: CredentialBroker,
        workspace_provider: WorkspaceProvider,
        settings: Settings,
    ):
        self.store = store
        self.execution = execution
        self.credentials = credentials
        self.workspace_provider = workspace_provider
        self.settings = settings
        set_store = getattr(execution, "set_store", None)
        if set_store is not None:
            set_store(store)
        self.execution_for: dict[str, ExecutionSession] = {}  # disposable thread_id -> session cache
        self.start_lock = asyncio.Lock()

    async def start_prompt(self, user_id: str, request: dict[str, Any], request_hash: str) -> Run:
        thread_id = request["threadId"]
        run_id = request["runId"]
        engine_str = request["forwardedProps"].get("engine")
        workspace_name = request["forwardedProps"]["workspace"]
        model = request["forwardedProps"].get("model")

        # Validate execution backend capabilities
        from agui_harness.domain import Capability
        capabilities = self.execution.capabilities()
        if Capability.STREAMING not in capabilities:
            raise HarnessError("INVALID_BACKEND", "Execution backend must support STREAMING", 500)
        if Capability.CANCELLATION not in capabilities:
            raise HarnessError("INVALID_BACKEND", "Execution backend must support CANCELLATION", 500)

        # Check for open interrupts before proceeding
        open_interrupts = await self.store.open_interrupts(thread_id)
        if open_interrupts:
            raise HarnessError("INVALID_RESUME", "thread has open interrupts; resume instead", 409)

        # Resolve workspace
        workspace = self.workspace_provider.resolve(user_id, workspace_name)

        async with self.start_lock:
            thread = await self.store.get_thread(thread_id)
            if thread is None:
                # New thread - engine is required!
                if engine_str is None:
                    raise HarnessError("INVALID_ENGINE", "Engine is required for new threads", 400)
                try:
                    engine = Engine(engine_str)
                except ValueError:
                    raise HarnessError("INVALID_ENGINE", f"Invalid engine: {engine_str}", 400)
                # Validate model against engine allowlist
                allowed_models = self.settings.engine_models.get(engine_str, [])
                if model is not None and allowed_models and model not in allowed_models:
                    raise HarnessError("INVALID_MODEL", f"Model {model} not allowed for engine {engine_str}", 400)
                thread = await self.store.create_thread(thread_id, user_id, workspace.id, engine, model)
            else:
                # Existing thread - use existing engine if not provided
                if thread.user_id != user_id:
                    raise HarnessError("FORBIDDEN", "Not your thread", 403)
                if engine_str is not None:
                    try:
                        engine = Engine(engine_str)
                    except ValueError:
                        raise HarnessError("INVALID_ENGINE", f"Invalid engine: {engine_str}", 400)
                    if thread.engine != engine:
                        raise HarnessError("ENGINE_MISMATCH", f"Thread already uses engine {thread.engine}", 409)
                    # Validate model against engine allowlist if engine provided
                    allowed_models = self.settings.engine_models.get(engine_str, [])
                    if model is not None and allowed_models and model not in allowed_models:
                        raise HarnessError("INVALID_MODEL", f"Model {model} not allowed for engine {engine_str}", 400)
                engine = thread.engine

            # Check for existing run
            existing_run = await self.store.get_run(run_id)
            if existing_run is not None:
                # Let store.create_run handle hash validation
                return await self.store.create_run(run_id, thread_id, RunKind.PROMPT, request_hash)

            # Check quota before creating run
            active_runs = await self.store.count_active_runs(user_id)
            if active_runs >= self.settings.per_user_active_runs:
                raise HarnessError("QUOTA_EXCEEDED", "Too many active runs", 429)

            # Create run
            run = await self.store.begin_turn(run_id, thread_id, RunKind.PROMPT, request_hash)

        # Extract prompt from messages
        prompt = ""
        for msg in request.get("messages", []):
            if msg.get("role") == "user":
                prompt = msg.get("content", "")

        # Drive the run in the background
        asyncio.create_task(self._drive_prompt(run, thread, prompt, workspace))

        return run

    async def stream(self, run: Run, user_id: str) -> AsyncIterator[StoredEvent]:
        thread = await self.store.get_thread(run.thread_id)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your run", 403)

        streamer = EventStreamer(self.store)
        async for event in streamer.run_events(run.thread_id, run.id):
            yield event

    async def restore_execution(self, thread_id: str) -> ExecutionSession:
        """Rehydrate a session and issue fresh credentials on any Worker."""
        sessions = await self.store.active_execution_sessions_for_thread(thread_id)
        if not sessions:
            raise HarnessError("EXECUTION_UNKNOWN", "execution state unknown after crash", 409)
        session = sessions[0]
        boundary = await self.store.read_recovery_boundary(thread_id)
        thread = await self.store.get_thread(thread_id)
        if thread is None:
            raise HarnessError("NOT_FOUND", "Thread not found", 404)
        for previous_lease in await self.store.active_leases_for_thread(thread_id):
            await self.credentials.revoke(previous_lease)
            await self.store.revoke_lease(previous_lease.provider_ref)
        lease = await self.credentials.issue({
            "key_name": f"ah-run-{boundary.run_id}",
            "models": [thread.model] if thread.model else [],
            "user_id": thread.user_id,
        })
        await self.store.create_lease(
            lease.provider_ref, lease.provider_ref, lease.endpoint, lease.expires_at, thread.id,
        )
        spec = replace(
            session.spec,
            lease=lease,
            native_session_ref=boundary.native_session_ref or session.spec.native_session_ref,
            generation=str(boundary.generation),
            execution_token=boundary.execution_token or "",
        )
        restored = replace(
            session,
            native_session_ref=spec.native_session_ref,
            spec=spec,
        )
        self.execution_for[thread_id] = restored
        return restored

    def mapper_events(self, mapper: AguiMapper, event: EngineEvent) -> list[dict[str, Any]]:
        mapped = mapper.map(event)
        # Ensure threadId and runId are present
        for payload in mapped:
            if "threadId" not in payload:
                payload["threadId"] = mapper.thread_id
            if "runId" not in payload and "type" in payload and payload["type"] == "RUN_FINISHED":
                payload["runId"] = mapper.run_id
        return mapped

    async def _drive_prompt(self, run: Run, thread: Thread, prompt: str, workspace: Any) -> None:
        lease: CredentialLease | None = None
        session: ExecutionSession | None = None
        try:
            scope = {
                "key_name": f"ah-run-{run.id}",
                "models": [thread.model] if thread.model else [],
                "user_id": thread.user_id,
            }
            lease = await self.credentials.issue(scope)
            await self.store.create_lease(lease.provider_ref, lease.provider_ref, lease.endpoint, lease.expires_at, thread.id)

            spec = SessionSpec(
                thread_id=thread.id,
                user_id=thread.user_id,
                engine=thread.engine,
                workspace_path=workspace.workspace_path,
                home_path=workspace.home_path,
                pvc_name=workspace.pvc_name,
                model=thread.model,
                lease=lease,
                native_session_ref=run.native_session_ref,
            )

            session = await self.execution.ensure_session(spec)

            await self.store.create_execution_session(
                session.id,
                session.backend_ref,
                session.native_session_ref,
                session.runner_url,
                "",  # Do not store runner_token
                thread.id,
                thread.user_id,
                thread.engine,
                spec.workspace_path,
                spec.home_path,
                spec.pvc_name,
                thread.model,
                lease,
            )
        except (SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError, HarnessError) as error:
            if session is not None:
                with contextlib.suppress(SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError, HarnessError):
                    await self.execution.close(session)
            if lease is not None:
                try:
                    await self.credentials.revoke(lease)
                except (SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError, HarnessError):
                    pass
                else:
                    await self.store.revoke_lease(lease.provider_ref)
            if isinstance(error, HarnessError):
                code, message = error.code, error.message
            else:
                code, message = "INTERNAL_ERROR", "An internal error occurred"
            await self.store.set_run_status(run.id, RunStatus.FAILED, code)
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": code, "message": message})
            return

        command = StartRunCommand(run_id=run.id, prompt=prompt, native_session_ref=session.native_session_ref)
        await self._drive(run, session, command, lease)

    async def _drive(self, run: Run, session: ExecutionSession, command: StartRunCommand, lease: CredentialLease) -> None:
        mapper = AguiMapper(run.thread_id, run.id)
        self.execution_for[run.thread_id] = session
        cleanup = True
        saw_terminal = False
        terminal_error: EngineEvent | None = None
        try:
            await self.store.set_run_status(run.id, RunStatus.RUNNING, preserve_cancelled=True)
            execution_token = await self.store.allocate_execution_token(run.id)
            session = replace(session, spec=replace(
                session.spec,
                generation=str(run.generation),
                execution_token=execution_token,
            ))
            self.execution_for[run.thread_id] = session
            await self.store.append_event(run, "RUN_STARTED", {"type": "RUN_STARTED", "threadId": run.thread_id, "runId": run.id})
            async for engine_event in self.execution.start_run(session, command):
                # Check if run was already cancelled - if so, stop processing
                current_run = await self.store.get_run(run.id)
                if current_run and current_run.status == RunStatus.CANCELLED:
                    # Already cancelled - emit one RUN_FINISHED with cancelled outcome and stop
                    await self.store.append_event(
                        run,
                        "RUN_FINISHED",
                        {
                            "type": "RUN_FINISHED",
                            "threadId": run.thread_id,
                            "runId": run.id,
                            "outcome": {"type": "cancelled"}
                        }
                    )
                    return

                if engine_event.kind in {"completed", "error"}:
                    saw_terminal = True
                    terminal_error = engine_event if engine_event.kind == "error" else None
                if engine_event.kind == "session_ref":
                    native_ref = engine_event.payload.get("reference")
                    if native_ref:
                        session = ExecutionSession(
                            id=session.id,
                            backend_ref=session.backend_ref,
                            native_session_ref=native_ref,
                            runner_url=session.runner_url,
                            runner_token=session.runner_token,
                            spec=session.spec,
                        )
                        if run.thread_id in self.execution_for:
                            self.execution_for[run.thread_id] = session
                        await self.store.update_native_session_ref(session.id, native_ref)
                mapped_events = self.mapper_events(mapper, engine_event)
                if engine_event.kind == "approval_requested":
                    cleanup = False
                    self.execution_for[run.thread_id] = session
                    payload = engine_event.payload
                    tool_call = payload.get("tool_call", {})
                    native_ref = session.native_session_ref
                    native_session_for = getattr(self.execution, "native_session_for", None)
                    if native_ref is None and native_session_for is not None:
                        native_ref = native_session_for(run.thread_id)
                    await self.store.request_approval(
                        run.id,
                        native_ref or "",
                        tool_call["id"],
                        tool_call["name"],
                        tool_call.get("input", {}),
                        tool_call["name"] not in {"read", "glob", "grep"},
                        payload["interrupt_id"],
                        execution_token,
                        mapped_events,
                        payload.get("ttl_seconds", 900),
                    )
                    pause = getattr(self.execution, "pause", None)
                    if pause is not None:
                        await pause(session)
                    if session.spec.lease is not None:
                        await self.credentials.revoke(session.spec.lease)
                        await self.store.revoke_lease(session.spec.lease.provider_ref)
                else:
                    for payload in mapped_events:
                        await self.store.append_event(run, payload["type"], payload)
                if engine_event.kind == "approval_requested":
                    break

            # After stream ends, check if run was cancelled
            current_run = await self.store.get_run(run.id)
            if current_run and current_run.status == RunStatus.CANCELLED:
                # Already cancelled - don't overwrite status
                return

            if cleanup and not saw_terminal:
                raise HarnessError("INCOMPLETE_EXECUTION", "Engine stream ended without a terminal event", 500)
            if terminal_error is not None:
                await self.store.set_run_status(
                    run.id,
                    RunStatus.FAILED,
                    terminal_error.payload.get("code", "ENGINE_ERROR"),
                    preserve_cancelled=True,
                )
            else:
                status = RunStatus.INTERRUPTED if not cleanup else RunStatus.SUCCEEDED
                await self.store.set_run_status(run.id, status, preserve_cancelled=True)
        except HarnessError as error:
            # Check if already cancelled before setting FAILED
            current_run = await self.store.get_run(run.id)
            if not current_run or current_run.status != RunStatus.CANCELLED:
                await self.store.set_run_status(run.id, RunStatus.FAILED, error.code, preserve_cancelled=True)
                await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": error.code, "message": error.message})
        except (SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
            # Check if already cancelled before setting FAILED
            current_run = await self.store.get_run(run.id)
            if not current_run or current_run.status != RunStatus.CANCELLED:
                # Catch non-HarnessError exceptions
                await self.store.set_run_status(run.id, RunStatus.FAILED, "INTERNAL_ERROR", preserve_cancelled=True)
                await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "INTERNAL_ERROR", "message": "An internal error occurred"})
        finally:
            if cleanup:
                await self.execution.close(session)
                await self.credentials.revoke(lease)
                try:
                    await self.store.revoke_lease(lease.provider_ref)
                except HarnessError as error:
                    if error.code != "NOT_FOUND":
                        raise
                if run.thread_id in self.execution_for:
                    del self.execution_for[run.thread_id]

    async def recover_active_turn(self, run_id: str, user_id: str) -> Run:
        """Restart an active Turn from durable state on a replacement Worker."""
        run = await self.store.get_run(run_id)
        if run is None:
            raise HarnessError("NOT_FOUND", "run not found", 404)
        thread = await self.store.get_thread(run.thread_id)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "not your thread", 403)
        if run.status in {
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.INTERRUPTED,
        }:
            return run

        boundary = await self.store.read_recovery_boundary(run.thread_id)
        if boundary.run_id != run.id:
            raise HarnessError("FENCED", "a newer Turn owns this Session", 409)
        session = await self.restore_execution(run.thread_id)
        if not session.native_session_ref:
            lease = session.spec.lease
            if lease is not None:
                await self.credentials.revoke(lease)
                await self.store.revoke_lease(lease.provider_ref)
            return await self.handle_orphan_run(run.id, user_id) or run

        decisions: list[ApprovalDecision] = []
        if run.kind == RunKind.RESUME:
            interrupts = await self.store.get_interrupts(run.thread_id)
            decisions = [
                ApprovalDecision(
                    interrupt_id=interrupt.id,
                    status=(
                        "cancelled"
                        if interrupt.status.value == "cancelled"
                        else "resolved"
                    ),
                    approved=(interrupt.response or {}).get("approved"),
                    message=(interrupt.response or {}).get("message"),
                )
                for interrupt in interrupts
                if interrupt.resolution_run_id == run.id
            ]
        execute_tools = getattr(self.execution, "execute_approved_tools", None)
        if execute_tools is not None and decisions:
            await execute_tools(session, decisions)
        self.schedule_resume(run, session, decisions)
        return run

    async def handle_orphan_run(self, run_id: str, user_id: str) -> Run | None:
        """Handle an orphan active run from a previous worker.

        If the run is already terminal, returns it without changes.
        If it's QUEUED/RUNNING, marks it FAILED with EXECUTION_UNKNOWN
        and cleans up resources.

        Args:
            run_id: The run ID to check
            user_id: The user ID (for cleanup)

        Returns:
            The final state of the run, or None if the run doesn't exist
        """
        existing_run = await self.store.get_run(run_id)
        if existing_run is None:
            return None

        # If already terminal, return it
        if existing_run.status in (
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.INTERRUPTED,
        ):
            return existing_run

        # Best-effort cleanup: revoke leases and close sessions
        try:
            active_sessions = await self.store.active_execution_sessions_for_thread(
                existing_run.thread_id
            )
            for session in active_sessions:
                with contextlib.suppress(SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
                    await self.execution.close(session)
                with contextlib.suppress(SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
                    await self.store.complete_execution_session(
                        session.id, ExecutionSessionStatus.FAILED
                    )
        except (SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
            pass

        try:
            active_leases = await self.store.active_leases_for_thread(
                existing_run.thread_id
            )
            for lease in active_leases:
                with contextlib.suppress(SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
                    await self.credentials.revoke(lease)
                with contextlib.suppress(SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
                    await self.store.revoke_lease(lease.provider_ref)
        except (SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
            pass

        # Mark the run as failed with EXECUTION_UNKNOWN
        updated_run = await self.store.set_run_status(
            run_id, RunStatus.FAILED, "EXECUTION_UNKNOWN"
        )

        # Record the error event
        await self.store.append_event(
            updated_run,
            "RUN_ERROR",
            {
                "type": "RUN_ERROR",
                "code": "EXECUTION_UNKNOWN",
                "message": "Previous execution state unknown after worker failure",
            },
        )

        return updated_run

    def schedule_resume(self, run: Run, session: ExecutionSession, decisions: list[ApprovalDecision]) -> None:
        asyncio.create_task(self._drive_resume(run, session, decisions))

    async def _drive_resume(self, run: Run, session: ExecutionSession, decisions: list[ApprovalDecision]) -> None:
        mapper = AguiMapper(run.thread_id, run.id)
        self.execution_for[run.thread_id] = session
        cleanup = True
        saw_terminal = False
        terminal_error: EngineEvent | None = None
        try:
            await self.store.set_run_status(run.id, RunStatus.RUNNING, preserve_cancelled=True)
            execution_token = await self.store.allocate_execution_token(run.id)
            session = replace(session, spec=replace(
                session.spec,
                generation=str(run.generation),
                execution_token=execution_token,
            ))
            self.execution_for[run.thread_id] = session
            await self.store.append_event(run, "RUN_STARTED", {"type": "RUN_STARTED", "threadId": run.thread_id, "runId": run.id})
            async for engine_event in self.execution.resume_run(session, run.id, decisions):
                if engine_event.kind in {"completed", "error"}:
                    saw_terminal = True
                    terminal_error = engine_event if engine_event.kind == "error" else None
                if engine_event.kind == "session_ref":
                    native_ref = engine_event.payload.get("reference")
                    if native_ref:
                        session = replace(session, native_session_ref=native_ref)
                        self.execution_for[run.thread_id] = session
                        await self.store.update_native_session_ref(session.id, native_ref)
                mapped_events = self.mapper_events(mapper, engine_event)
                if engine_event.kind == "approval_requested":
                    cleanup = False
                    self.execution_for[run.thread_id] = session
                    payload = engine_event.payload
                    tool_call = payload.get("tool_call", {})
                    native_ref = session.native_session_ref
                    native_session_for = getattr(self.execution, "native_session_for", None)
                    if native_ref is None and native_session_for is not None:
                        native_ref = native_session_for(run.thread_id)
                    await self.store.request_approval(
                        run.id,
                        native_ref or "",
                        tool_call["id"],
                        tool_call["name"],
                        tool_call.get("input", {}),
                        tool_call["name"] not in {"read", "glob", "grep"},
                        payload["interrupt_id"],
                        execution_token,
                        mapped_events,
                        payload.get("ttl_seconds", 900),
                    )
                    pause = getattr(self.execution, "pause", None)
                    if pause is not None:
                        await pause(session)
                    if session.spec.lease is not None:
                        await self.credentials.revoke(session.spec.lease)
                        await self.store.revoke_lease(session.spec.lease.provider_ref)
                else:
                    for payload in mapped_events:
                        await self.store.append_event(run, payload["type"], payload)
                if engine_event.kind == "approval_requested":
                    break
            if cleanup and not saw_terminal:
                raise HarnessError("INCOMPLETE_EXECUTION", "Engine stream ended without a terminal event", 500)
            if terminal_error is not None:
                await self.store.set_run_status(
                    run.id,
                    RunStatus.FAILED,
                    terminal_error.payload.get("code", "ENGINE_ERROR"),
                    preserve_cancelled=True,
                )
            else:
                status = RunStatus.INTERRUPTED if not cleanup else RunStatus.SUCCEEDED
                await self.store.set_run_status(run.id, status, preserve_cancelled=True)
        except HarnessError as error:
            await self.store.set_run_status(run.id, RunStatus.FAILED, error.code, preserve_cancelled=True)
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": error.code, "message": error.message})
        except (SQLAlchemyError, OSError, ValueError, TypeError, AttributeError, LookupError):
            await self.store.set_run_status(run.id, RunStatus.FAILED, "INTERNAL_ERROR", preserve_cancelled=True)
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "INTERNAL_ERROR", "message": "An internal error occurred"})
        finally:
            if cleanup:
                # Get lease from session spec if present
                lease = session.spec.lease if session.spec else None
                if lease:
                    await self.execution.close(session)
                    await self.credentials.revoke(lease)
                    await self.store.revoke_lease(lease.provider_ref)
                if run.thread_id in self.execution_for:
                    del self.execution_for[run.thread_id]
