from __future__ import annotations
import asyncio
from typing import Any, AsyncIterator
from agui_harness.domain import (
    Run,
    Thread,
    RunStatus,
    RunKind,
    Engine,
    StartRunCommand,
    CredentialLease,
    SessionSpec,
    EngineEvent,
    StoredEvent,
)
from agui_harness.ports.store import StateStore
from agui_harness.ports.execution import ExecutionBackend
from agui_harness.ports.credentials import CredentialBroker
from agui_harness.errors import HarnessError
from agui_harness.agui.events import AguiMapper


class RunService:
    def __init__(self, store: StateStore, execution: ExecutionBackend, credentials: CredentialBroker):
        self.store = store
        self.execution = execution
        self.credentials = credentials
        self.execution_for: dict[str, Any] = {}  # thread_id -> session for approval pending runs

    async def start_prompt(self, user_id: str, request: dict[str, Any], request_hash: str) -> Run:
        thread_id = request["threadId"]
        run_id = request["runId"]
        engine_str = request["forwardedProps"]["engine"]
        workspace_id = request["forwardedProps"]["workspace"]
        model = request["forwardedProps"].get("model")

        try:
            engine = Engine(engine_str)
        except ValueError:
            raise HarnessError("INVALID_ENGINE", f"Invalid engine: {engine_str}", 400)

        thread = await self.store.get_thread(thread_id)
        if thread is None:
            thread = await self.store.create_thread(thread_id, user_id, workspace_id, engine, model)
        elif thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your thread", 403)

        # Check for existing run
        existing_run = await self.store.get_run(run_id)
        if existing_run is not None:
            # Verify the existing run's thread belongs to this user
            existing_thread = await self.store.get_thread(existing_run.thread_id)
            if existing_thread and existing_thread.user_id != user_id:
                raise HarnessError("FORBIDDEN", "Not your run", 403)

        # Create run - this handles idempotency and hash conflict checks
        run = await self.store.create_run(run_id, thread_id, RunKind.PROMPT, request_hash)

        # Only proceed with driving if this is a new run (not existing)
        if existing_run is None:
            # Check quota
            active_runs = await self.store.count_active_runs(user_id)
            if active_runs > 1:  # Count includes our new QUEUED run
                raise HarnessError("QUOTA_EXCEEDED", "Too many active runs", 429)

            # Extract prompt from messages
            prompt = ""
            for msg in request.get("messages", []):
                if msg.get("role") == "user":
                    prompt = msg.get("content", "")

            # Drive the run in the background
            asyncio.create_task(self._drive_prompt(run, thread, prompt))

        return run

    async def stream(self, run: Run, user_id: str) -> AsyncIterator[StoredEvent]:
        thread = await self.store.get_thread(run.thread_id)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your run", 403)

        after = 0
        while True:
            events = await self.store.list_events(run.thread_id, after=after, run_id=run.id)
            for event in events:
                yield event
                after = event.seq

            # Check if run is terminal
            current_run = await self.store.get_run(run.id)
            if current_run and current_run.status in [RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.INTERRUPTED, RunStatus.CANCELLED]:
                break

            await asyncio.sleep(0.01)

    def mapper_events(self, mapper: AguiMapper, event: EngineEvent) -> list[dict[str, Any]]:
        mapped = mapper.map(event)
        # Ensure threadId and runId are present
        for payload in mapped:
            if "threadId" not in payload:
                payload["threadId"] = mapper.thread_id
            if "runId" not in payload and "type" in payload and payload["type"] == "RUN_FINISHED":
                payload["runId"] = mapper.run_id
        return mapped

    async def _drive_prompt(self, run: Run, thread: Thread, prompt: str) -> None:
        scope = {
            "key_name": f"ah-run-{run.id}",
            "models": [thread.model] if thread.model else [],
            "user_id": thread.user_id,
        }
        lease = await self.credentials.issue(scope)
        await self.store.create_lease(lease.provider_ref, lease.provider_ref, lease.endpoint, lease.expires_at)

        spec = SessionSpec(
            thread_id=thread.id,
            user_id=thread.user_id,
            engine=thread.engine,
            workspace_path=f"/workspaces/{thread.workspace_id}",
            home_path="/home/harness",
            pvc_name=f"ah-user-{thread.user_id}",
            model=thread.model,
            lease=lease,
        )

        session = await self.execution.ensure_session(spec)

        await self.store.create_execution_session(
            session.id,
            session.backend_ref,
            session.native_session_ref,
            session.runner_url,
            session.runner_token,
            thread.id,
            thread.user_id,
            thread.engine,
            spec.workspace_path,
            spec.home_path,
            spec.pvc_name,
            thread.model,
            lease,
        )

        command = StartRunCommand(run_id=run.id, prompt=prompt)
        await self._drive(run, session, command, lease)

    async def _drive(self, run: Run, session: Any, command: StartRunCommand, lease: CredentialLease) -> None:
        mapper = AguiMapper(run.thread_id, run.id)
        cleanup = True
        try:
            await self.store.set_run_status(run.id, RunStatus.RUNNING)
            await self.store.append_event(run, "RUN_STARTED", {"type": "RUN_STARTED", "threadId": run.thread_id, "runId": run.id})
            async for engine_event in self.execution.start_run(session, command):
                if engine_event.kind == "approval_requested":
                    cleanup = False
                    self.execution_for[run.thread_id] = session
                for payload in self.mapper_events(mapper, engine_event):
                    await self.store.append_event(run, payload["type"], payload)
            status = RunStatus.INTERRUPTED if not cleanup else RunStatus.SUCCEEDED
            await self.store.set_run_status(run.id, status)
        except HarnessError as error:
            await self.store.set_run_status(run.id, RunStatus.FAILED, error.code)
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": error.code, "message": error.message})
        finally:
            if cleanup:
                await self.execution.close(session)
                await self.credentials.revoke(lease)
                if run.thread_id in self.execution_for:
                    del self.execution_for[run.thread_id]
