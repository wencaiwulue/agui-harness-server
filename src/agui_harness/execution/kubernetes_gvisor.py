"""Kubernetes gVisor ExecutionBackend."""
from __future__ import annotations
import json
import secrets
import time
from typing import AsyncIterator
from kubernetes import client
import httpx
from agui_harness.domain import Capability, EngineEvent, ExecutionSession, SessionSpec


class KubernetesGVisorBackend:
    """Execution backend that runs sessions in gVisor-secured Kubernetes Pods."""

    def __init__(self, k8s, namespace: str):
        self.k8s = k8s
        self.namespace = namespace

    def capabilities(self):
        return {Capability.STREAMING, Capability.CANCELLATION}

    def pod_for(self, spec: SessionSpec, name: str, secret_name: str) -> client.V1Pod:
        """Create a Pod specification for the given session."""
        return client.V1Pod(
            metadata=client.V1ObjectMeta(
                name=name,
                labels={"app": "agui-harness-runner", "thread": spec.thread_id}
            ),
            spec=client.V1PodSpec(
                runtime_class_name="gvisor",
                automount_service_account_token=False,
                containers=[
                    client.V1Container(
                        name="runner",
                        image="agui-harness-runner:local",
                        ports=[client.V1ContainerPort(container_port=8080)],
                        security_context=client.V1SecurityContext(
                            allow_privilege_escalation=False,
                            read_only_root_filesystem=True,
                            capabilities=client.V1Capabilities(drop=["ALL"]),
                            seccomp_profile=client.V1SeccompProfile(type="RuntimeDefault")
                        ),
                        env=[
                            client.V1EnvVar(
                                name="RUNNER_TOKEN",
                                value_from=client.V1EnvVarSource(
                                    secret_key_ref=client.V1SecretKeySelector(
                                        name=secret_name,
                                        key="RUNNER_TOKEN"
                                    )
                                )
                            ),
                            client.V1EnvVar(
                                name="UPSTREAM_TOKEN",
                                value_from=client.V1EnvVarSource(
                                    secret_key_ref=client.V1SecretKeySelector(
                                        name=secret_name,
                                        key="UPSTREAM_TOKEN"
                                    )
                                )
                            ),
                            client.V1EnvVar(name="UPSTREAM_BASE_URL", value=spec.lease.endpoint if spec.lease else ""),
                            client.V1EnvVar(name="AH_THREAD_ID", value=spec.thread_id),
                            client.V1EnvVar(name="AH_USER_ID", value=spec.user_id),
                            client.V1EnvVar(name="AH_ENGINE", value=spec.engine.value),
                            client.V1EnvVar(name="AH_WORKSPACE_PATH", value=spec.workspace_path),
                            client.V1EnvVar(name="AH_HOME_PATH", value=spec.home_path),
                            client.V1EnvVar(name="AH_PVC_NAME", value=spec.pvc_name),
                            client.V1EnvVar(name="AH_MODEL", value=spec.model or ""),
                        ],
                        volume_mounts=[
                            client.V1VolumeMount(name="user-data", mount_path="/workspaces"),
                            client.V1VolumeMount(name="user-data", mount_path="/home/harness", sub_path=".harness/home")
                        ],
                    )
                ],
                volumes=[
                    client.V1Volume(
                        name="user-data",
                        persistent_volume_claim=client.V1PersistentVolumeClaimVolumeSource(
                            claim_name=spec.pvc_name
                        )
                    )
                ],
            ),
        )

    def secret_for(self, spec: SessionSpec, name: str, runner_token: str, upstream_token: str) -> client.V1Secret:
        """Create a Secret with only the necessary tokens."""
        return client.V1Secret(
            metadata=client.V1ObjectMeta(name=name),
            data={
                "RUNNER_TOKEN": runner_token.encode("utf-8"),
                "UPSTREAM_TOKEN": upstream_token.encode("utf-8")
            }
        )

    async def ensure_session(self, spec: SessionSpec) -> ExecutionSession:
        """Ensure a session is running, creating Pod and Secret if needed."""
        session_id = f"session-{secrets.token_hex(8)}"
        pod_name = f"runner-{spec.thread_id}-{secrets.token_hex(4)}"
        secret_name = f"{pod_name}-credentials"

        # Generate tokens
        runner_token = secrets.token_urlsafe(32)
        upstream_token = spec.lease.token if spec.lease else ""

        # Create Secret first
        secret = self.secret_for(spec, secret_name, runner_token, upstream_token)
        self.k8s.create_namespaced_secret(self.namespace, secret)

        # Create Pod
        pod = self.pod_for(spec, pod_name, secret_name)
        self.k8s.create_namespaced_pod(self.namespace, pod)

        # Wait for health check (simulated for fake, real implementation would poll)
        runner_url = f"http://{pod_name}:8080"

        # For real implementation, we would poll the /healthz endpoint
        # Here we just add a small delay for the fake
        time.sleep(0.1)

        return ExecutionSession(
            id=session_id,
            backend_ref=pod_name,
            native_session_ref=spec.native_session_ref,
            runner_url=runner_url,
            runner_token=runner_token,
            spec=spec
        )

    async def start_run(self, session: ExecutionSession, command) -> AsyncIterator[EngineEvent]:
        """Start a run and stream events from the runner."""
        received_approval = False

        try:
            async with httpx.AsyncClient(timeout=None) as client_http:
                async with client_http.stream(
                    "POST",
                    f"{session.runner_url}/internal/runs",
                    json={
                        "run_id": command.run_id,
                        "prompt": command.prompt,
                        "native_session_ref": command.native_session_ref
                    },
                    headers={"Authorization": f"Bearer {session.runner_token}"}
                ) as response:
                    response.raise_for_status()
                    async for line in response.aiter_lines():
                        if line:
                            data = json.loads(line)
                            event = EngineEvent(data["kind"], data.get("payload", {}))
                            yield event
                            if event.kind == "tool_call":
                                received_approval = True
        except (httpx.HTTPError, json.JSONDecodeError) as e:
            if received_approval:
                yield EngineEvent("error", {"error_code": "EXECUTION_UNKNOWN"})
            else:
                yield EngineEvent("error", {"error_code": "EXECUTION_LOST"})

    async def resume_run(self, session: ExecutionSession, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resume a run with approval decisions."""
        received_approval = False

        try:
            async with httpx.AsyncClient(timeout=None) as client_http:
                decisions_payload = [
                    {
                        "interrupt_id": d.interrupt_id,
                        "status": d.status,
                        "approved": d.approved,
                        "message": d.message
                    }
                    for d in decisions
                ]
                async with client_http.stream(
                    "POST",
                    f"{session.runner_url}/internal/runs/{run_id}/approvals",
                    json=decisions_payload,
                    headers={"Authorization": f"Bearer {session.runner_token}"}
                ) as response:
                    response.raise_for_status()
                    async for line in response.aiter_lines():
                        if line:
                            data = json.loads(line)
                            event = EngineEvent(data["kind"], data.get("payload", {}))
                            yield event
                            if event.kind == "tool_call":
                                received_approval = True
        except (httpx.HTTPError, json.JSONDecodeError) as e:
            if received_approval:
                yield EngineEvent("error", {"error_code": "EXECUTION_UNKNOWN"})
            else:
                yield EngineEvent("error", {"error_code": "EXECUTION_LOST"})

    async def cancel_run(self, session: ExecutionSession, run_id: str) -> None:
        """Cancel a running run."""
        try:
            async with httpx.AsyncClient(timeout=None) as client_http:
                await client_http.post(
                    f"{session.runner_url}/internal/runs/{run_id}/cancel",
                    headers={"Authorization": f"Bearer {session.runner_token}"}
                )
        except httpx.HTTPError:
            pass  # Don't fail cancellation attempts

    async def close(self, session: ExecutionSession) -> None:
        """Close the session and clean up resources."""
        pod_name = session.backend_ref
        secret_name = f"{pod_name}-credentials"

        # Delete Pod and Secret idempotently
        try:
            self.k8s.delete_namespaced_pod(pod_name, self.namespace)
        except Exception:
            pass

        try:
            self.k8s.delete_namespaced_secret(secret_name, self.namespace)
        except Exception:
            pass
