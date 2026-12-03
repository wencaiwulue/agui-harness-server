import hashlib

from agui_harness.domain import CredentialLease, Engine, HarnessContext, SessionSpec
from agui_harness.errors import HarnessError
from agui_harness.harness.lazy_sandbox import LazySandbox
from agui_harness.harness.native_claude import NativeClaudeDriver
from agui_harness.runner.drivers.codex import CodexDriver
from agui_harness.session.postgres import PostgresSessionStore


class ClaudeHarnessFactory:
    def __init__(self, database_url: str, provider) -> None:
        self.database_url = database_url
        self.provider = provider

    def create(self, context: HarnessContext, credentials: CredentialLease) -> NativeClaudeDriver:
        spec = SessionSpec(
            thread_id=context.session_id,
            user_id=context.tenant_id,
            engine=context.engine,
            workspace_path=context.workspace_path,
            home_path=context.home_path,
            pvc_name=context.pvc_name,
            model=context.model,
            lease=credentials,
            native_session_ref=context.native_session_ref,
            generation=str(context.generation),
            execution_token=context.execution_token,
        )

        def store_factory(project_key: str) -> PostgresSessionStore:
            return PostgresSessionStore(self.database_url, context.tenant_id, project_key)

        return NativeClaudeDriver(spec, store_factory, LazySandbox(self.provider, spec))


class CodexHarnessFactory:
    def __init__(self, rpc_factory=None) -> None:
        self.rpc_factory = rpc_factory

    def create(self, context: HarnessContext, credentials: CredentialLease) -> CodexDriver:
        spec = SessionSpec(
            thread_id=context.session_id,
            user_id=context.tenant_id,
            engine=context.engine,
            workspace_path=context.workspace_path,
            home_path=context.home_path,
            pvc_name=context.pvc_name,
            model=context.model,
            lease=credentials,
            native_session_ref=context.native_session_ref,
            generation=str(context.generation),
            execution_token=context.execution_token,
        )
        rpc = self.rpc_factory(spec) if self.rpc_factory is not None else None
        return CodexDriver(spec, rpc=rpc)


class HarnessFactory:
    """Select the configured Harness engine without provider-specific routes."""

    def __init__(self, database_url: str, provider, rpc_factory=None) -> None:
        self.database_url = database_url
        self.provider = provider
        self.rpc_factory = rpc_factory

    def create(self, context: HarnessContext, credentials: CredentialLease):
        spec = SessionSpec(
            thread_id=context.session_id,
            user_id=context.tenant_id,
            engine=context.engine,
            workspace_path=context.workspace_path,
            home_path=context.home_path,
            pvc_name=context.pvc_name,
            model=context.model,
            lease=credentials,
            native_session_ref=context.native_session_ref,
            generation=str(context.generation),
            execution_token=context.execution_token,
        )

        def store_factory(project_key: str) -> PostgresSessionStore:
            return PostgresSessionStore(self.database_url, context.tenant_id, project_key)

        return self.create_for_spec(spec, store_factory, LazySandbox(self.provider, spec))

    def create_for_spec(self, spec: SessionSpec, store_factory, sandbox):
        if spec.engine == Engine.CLAUDE_CODE:
            return NativeClaudeDriver(spec, store_factory, sandbox)
        if spec.engine == Engine.CODEX:
            rpc = self.rpc_factory(spec) if self.rpc_factory is not None else None
            identity = hashlib.sha256(
                f"{spec.user_id}:{spec.pvc_name}".encode()
            ).hexdigest()
            return CodexDriver(
                spec,
                rpc=rpc,
                session_store=store_factory(f"codex-{identity}"),
            )
        raise HarnessError("INVALID_ENGINE", f"Unsupported engine: {spec.engine}", 400)
