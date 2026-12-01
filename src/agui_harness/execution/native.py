import uuid
from collections.abc import AsyncIterator
from typing import Any

from agui_harness.domain import Capability, EngineEvent, ExecutionSession, SessionSpec
from agui_harness.harness.lazy_sandbox import LazySandbox
from agui_harness.harness.native_claude import NativeClaudeDriver
from agui_harness.session.postgres import PostgresSessionStore


class NativeExecutionBackend:
    """Run native Claude in the Worker and provision Sandbox only for tool calls."""

    def __init__(self, database_url: str, sandbox_provider, *, driver_factory=NativeClaudeDriver) -> None:
        self.database_url = database_url
        self.sandbox_provider = sandbox_provider
        self.driver_factory = driver_factory
        self.drivers: dict[str, Any] = {}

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

            self.drivers[thread_id] = self.driver_factory(spec, store_factory, sandbox)
        return self.drivers[thread_id]

    async def start_run(self, session: ExecutionSession, command) -> AsyncIterator[EngineEvent]:
        driver = self._driver(session)
        await driver.start_session(session.spec)
        async for event in driver.start_turn(command):
            yield event

    async def resume_run(self, session: ExecutionSession, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        driver = self.drivers.get(session.spec.thread_id)
        if driver is None:
            yield EngineEvent("error", {
                "code": "EXECUTION_UNKNOWN",
                "message": "Previous native execution state is unavailable",
            })
            return
        async for event in driver.resolve_approval(run_id, decisions):
            yield event

    async def cancel_run(self, session: ExecutionSession, run_id: str) -> None:
        driver = self.drivers.get(session.spec.thread_id)
        if driver is not None:
            await driver.cancel(run_id)

    async def close(self, session: ExecutionSession) -> None:
        driver = self.drivers.pop(session.spec.thread_id, None)
        if driver is not None:
            await driver.close()
