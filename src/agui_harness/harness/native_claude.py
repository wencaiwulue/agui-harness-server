import contextlib
import hashlib
import uuid
from pathlib import Path

from claude_agent_sdk import project_key_for_directory

from agui_harness.harness.claude import build_claude_options
from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver


class NativeClaudeDriver(ClaudeCodeDriver):
    """Run native Claude Code in the Harness, with all workspace tools remote."""

    def __init__(self, spec, session_store_factory, sandbox) -> None:
        super().__init__(spec)
        self.session_store_factory = session_store_factory
        self.sandbox = sandbox
        self.native_session_id = spec.native_session_ref or str(uuid.uuid4())
        workspace_key = hashlib.sha256(f"{spec.user_id}:{spec.pvc_name}".encode()).hexdigest()
        self.virtual_cwd = Path("/harness/projects") / workspace_key
        self.session_store = session_store_factory(project_key_for_directory(self.virtual_cwd))

    def options(self):
        env = {}
        if self.spec.lease:
            env = {
                "ANTHROPIC_BASE_URL": self.spec.lease.endpoint,
                "ANTHROPIC_AUTH_TOKEN": self.spec.lease.token,
            }
        return build_claude_options(
            session_store=self.session_store,
            sandbox=self.sandbox,
            session_id=self.native_session_id,
            model=self.spec.model,
            cwd=self.virtual_cwd,
            env=env,
            can_use_tool=self._can_use_tool,
            resume=self.spec.native_session_ref is not None,
        )

    async def _wait_for_commit(self, entry_uuid: str | None) -> None:
        if entry_uuid:
            await self.session_store.wait_for_uuid(self.native_session_id, entry_uuid)

    async def _convert_assistant_message(self, msg) -> None:
        await self._wait_for_commit(msg.uuid)
        await super()._convert_assistant_message(msg)

    async def _convert_user_message(self, msg) -> None:
        await self._wait_for_commit(msg.uuid)
        await super()._convert_user_message(msg)

    async def start_session(self, spec) -> None:
        self.spec = spec
        self.virtual_cwd.mkdir(parents=True, exist_ok=True)
        await super().start_session(spec)

    async def cancel(self, run_id: str) -> None:
        for tool_use_id in self.pending_tool_inputs:
            with contextlib.suppress(Exception):
                await self.sandbox.cancel(f"{self.native_session_id}:{tool_use_id}")
        await super().cancel(run_id)

    async def close(self) -> None:
        try:
            await super().close()
        finally:
            await self.sandbox.close()
            await self.session_store.close()
