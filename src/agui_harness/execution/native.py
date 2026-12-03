import contextlib
import uuid
from collections.abc import AsyncIterator
from typing import Any

from agui_harness.domain import (
    CONTINUATION_PROMPT,
    Capability,
    EngineEvent,
    ExecutionSession,
    SessionSpec,
    ToolResult,
    TurnCommand,
    TurnKind,
    WorkspaceLease,
)
from agui_harness.harness.factory import HarnessFactory
from agui_harness.harness.lazy_sandbox import LazySandbox
from agui_harness.session.postgres import PostgresSessionStore
from agui_harness.tools.executor import ToolExecutor


class NativeExecutionBackend:
    """Run native Harnesses in Workers and provision Sandbox only for tools."""

    def __init__(self, database_url: str, sandbox_provider, *, driver_factory=None, store=None) -> None:
        self.database_url = database_url
        self.sandbox_provider = sandbox_provider
        self.driver_factory = driver_factory
        self.harness_factory = HarnessFactory(database_url, sandbox_provider)
        self.drivers: dict[str, Any] = {}
        self.store = store

    def set_store(self, store) -> None:
        self.store = store

    def capabilities(self):
        return {Capability.STREAMING, Capability.CANCELLATION}

    async def migrate(self) -> None:
        store = PostgresSessionStore(self.database_url, "schema", "schema")
        try:
            await store.migrate()
        finally:
            await store.close()

    async def ensure_session(self, spec: SessionSpec) -> ExecutionSession:
        return ExecutionSession(
            id=f"native-{uuid.uuid4().hex}",
            backend_ref=f"harness-{spec.thread_id}",
            native_session_ref=spec.native_session_ref,
            runner_url="",
            runner_token=None,
            spec=spec,
        )

    def _driver(self, session: ExecutionSession):
        thread_id = session.spec.thread_id
        if thread_id not in self.drivers:
            spec = session.spec
            sandbox = LazySandbox(self.sandbox_provider, spec)

            def store_factory(project_key: str) -> PostgresSessionStore:
                return PostgresSessionStore(self.database_url, spec.user_id, project_key)

            if self.driver_factory is None:
                self.drivers[thread_id] = self.harness_factory.create_for_spec(
                    spec, store_factory, sandbox,
                )
            else:
                self.drivers[thread_id] = self.driver_factory(spec, store_factory, sandbox)
        return self.drivers[thread_id]

    def native_session_for(self, thread_id: str) -> str | None:
        driver = self.drivers.get(thread_id)
        return (
            getattr(driver, "native_session_id", None)
            or getattr(driver, "native_session_ref", None)
        )

    async def start_run(self, session: ExecutionSession, command) -> AsyncIterator[EngineEvent]:
        driver = self._driver(session)
        await driver.start_session(session.spec)
        async for event in driver.start_turn(command):
            yield event

    async def pause(self, session: ExecutionSession) -> None:
        driver = self.drivers.pop(session.spec.thread_id, None)
        if driver is not None:
            await driver.close()

    async def execute_approved_tools(self, session: ExecutionSession, decisions) -> None:
        if self.store is None:
            raise ValueError("NativeExecutionBackend requires the durable store")
        spec = session.spec
        if spec.lease is None:
            raise ValueError("Approved tool execution requires a credential lease")
        executor = ToolExecutor(self.store, self.sandbox_provider)
        for decision in decisions:
            interrupts = await self.store.get_interrupts(spec.thread_id)
            interrupt = next(item for item in interrupts if item.id == decision.interrupt_id)
            record = await self.store.get_tool_call(spec.thread_id, interrupt.tool_call_id)
            if record is None:
                raise ValueError("Approved ToolCall is missing")
            if decision.approved and decision.status != "cancelled":
                lease = WorkspaceLease(
                    user_id=spec.user_id,
                    workspace_id=spec.lease.provider_ref,
                    pvc_name=spec.pvc_name,
                    generation=int(spec.generation),
                    execution_token=spec.execution_token,
                    workspace_path=spec.workspace_path,
                )
                handle = await self.sandbox_provider.provision(lease)
                try:
                    result = await executor.execute(record.call, lease, handle)
                finally:
                    with contextlib.suppress(Exception):
                        await self.sandbox_provider.destroy(handle)
            else:
                result = ToolResult(
                    {"content": [{"type": "text", "text": decision.message or "denied"}]},
                    is_error=True,
                )
            driver = self._driver(session)
            recorder = getattr(driver, "record_tool_result", None)
            if recorder is not None:
                await recorder(record.call, result)

    async def resume_run(self, session: ExecutionSession, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        if not session.native_session_ref:
            yield EngineEvent("error", {
                "code": "EXECUTION_UNKNOWN",
                "message": "No durable native session checkpoint is available",
            })
            return
        driver = self._driver(session)
        command = TurnCommand(
            session_id=session.spec.thread_id,
            turn_id=run_id,
            kind=TurnKind.CONTINUE,
            prompt=CONTINUATION_PROMPT,
            native_session_ref=session.native_session_ref,
            generation=int(session.spec.generation),
            execution_token=session.spec.execution_token,
        )
        async for event in driver.run(command):
            yield event

    async def cancel_run(self, session: ExecutionSession, run_id: str) -> None:
        driver = self.drivers.get(session.spec.thread_id)
        if driver is not None:
            await driver.cancel(run_id)

    async def close(self, session: ExecutionSession) -> None:
        driver = self.drivers.pop(session.spec.thread_id, None)
        if driver is not None:
            await driver.close()
