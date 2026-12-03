"""Kubernetes gVisor adapter for credential-free Sandbox Pods."""

from datetime import UTC, datetime, timedelta

from kubernetes import client

from agui_harness.domain import (
    CredentialLease,
    Engine,
    SandboxHandle,
    SessionSpec,
    ToolCall,
    ToolResult,
    WorkspaceLease,
)
from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend
from agui_harness.harness.http_sandbox import HttpSandbox


class KubernetesSandboxBackend(KubernetesGVisorBackend):
    DEFAULT_IMAGE = "agui-harness-sandbox:local"
    POD_PREFIX = "sandbox"

    def __init__(self, *args, transport=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.transport = transport
        self._destroyed: set[str] = set()

    async def provision(self, lease: WorkspaceLease) -> SandboxHandle:
        # Adapt the generic workspace lease to the existing Pod builder. No
        # model credential is created or attached to the Sandbox.
        credential = CredentialLease(
            provider_ref=lease.workspace_id,
            endpoint="",
            token="",
            expires_at=datetime.now(UTC) + timedelta(minutes=15),
        )
        spec = SessionSpec(
            thread_id=lease.workspace_id,
            user_id=lease.user_id,
            engine=Engine.CLAUDE_CODE,
            workspace_path=lease.workspace_path,
            home_path="/home/harness",
            pvc_name=lease.pvc_name,
            model=None,
            lease=credential,
            generation=str(lease.generation),
            execution_token=lease.execution_token,
        )
        session = await self.ensure_session(spec)
        return SandboxHandle(session.backend_ref, session.runner_url, session.runner_token or "", lease)

    async def execute(self, handle: SandboxHandle, call: ToolCall) -> ToolResult:
        sandbox = HttpSandbox(
            handle.endpoint,
            token=handle.token,
            lease=handle.workspace_lease.workspace_id,
            generation=str(handle.workspace_lease.generation),
            execution_token=handle.workspace_lease.execution_token,
            transport=self.transport,
        )
        try:
            result = await sandbox.execute(call.name, call.input, call.idempotency_key)
            return ToolResult(result, result.get("is_error", False))
        finally:
            await sandbox.close()

    async def cancel(self, handle: SandboxHandle) -> None:
        # A Turn has one active Sandbox, so deleting it cancels all its work.
        await self.destroy(handle)

    async def destroy(self, handle: SandboxHandle) -> None:
        if handle.id in self._destroyed:
            return
        await self._close_resources(handle.id, f"{handle.id}-credentials")
        self._destroyed.add(handle.id)

    def pod_for(self, spec, name: str, secret_name: str) -> client.V1Pod:
        if not spec.lease:
            raise ValueError("SandboxSpec requires a workspace lease identifier")
        return client.V1Pod(
            metadata=client.V1ObjectMeta(
                name=name,
                labels={"app": "agui-harness-sandbox", "thread": spec.thread_id},
            ),
            spec=client.V1PodSpec(
                runtime_class_name=self.runtime_class_name,
                automount_service_account_token=False,
                containers=[
                    client.V1Container(
                        name="sandbox",
                        image=self.image,
                        ports=[client.V1ContainerPort(container_port=8080)],
                        resources=client.V1ResourceRequirements(
                            requests={"cpu": self.cpu_request, "memory": self.memory_request},
                            limits={"cpu": self.cpu_limit, "memory": self.memory_limit},
                        ),
                        security_context=client.V1SecurityContext(
                            allow_privilege_escalation=False,
                            read_only_root_filesystem=True,
                            capabilities=client.V1Capabilities(drop=["ALL"]),
                            seccomp_profile=client.V1SeccompProfile(type="RuntimeDefault"),
                        ),
                        env=[
                            client.V1EnvVar(
                                name="SANDBOX_TOKEN",
                                value_from=client.V1EnvVarSource(
                                    secret_key_ref=client.V1SecretKeySelector(
                                        name=secret_name,
                                        key="SANDBOX_TOKEN",
                                    )
                                ),
                            ),
                            client.V1EnvVar(name="AH_WORKSPACE_PATH", value=spec.workspace_path),
                            client.V1EnvVar(name="AH_WORKSPACE_LEASE", value=spec.lease.provider_ref),
                            client.V1EnvVar(name="AH_FENCING_GENERATION", value=spec.generation),
                            client.V1EnvVar(name="AH_EXECUTION_TOKEN", value=spec.execution_token),
                        ],
                        volume_mounts=[
                            client.V1VolumeMount(name="user-data", mount_path="/workspaces"),
                        ],
                    )
                ],
                volumes=[
                    client.V1Volume(
                        name="user-data",
                        persistent_volume_claim=client.V1PersistentVolumeClaimVolumeSource(
                            claim_name=spec.pvc_name
                        ),
                    )
                ],
            ),
        )

    def secret_for(self, spec, name: str, runner_token: str, _upstream_token: str) -> client.V1Secret:
        return client.V1Secret(
            metadata=client.V1ObjectMeta(name=name),
            string_data={"SANDBOX_TOKEN": runner_token},
        )
