"""Kubernetes gVisor ExecutionBackend."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import secrets
from collections.abc import AsyncIterator
from typing import Any

import httpx
from kubernetes import client

from agui_harness.domain import Capability, EngineEvent, ExecutionSession, SessionSpec

logger = logging.getLogger(__name__)


def _dns_label(value: str, max_length: int = 63) -> str:
    normalized = re.sub(r"[^a-z0-9-]+", "-", value.lower()).strip("-")
    return normalized[:max_length].rstrip("-") or "thread"


def _is_not_found(error: Exception) -> bool:
    """Check if an error is a genuine 404 Not Found."""
    # Check for Kubernetes client ApiException
    if hasattr(error, 'status'):
        return error.status == 404
    # Check for httpx.HTTPStatusError
    if hasattr(error, 'response') and hasattr(error.response, 'status_code'):
        return error.response.status_code == 404
    # Check for string hints from fake client (for testing)
    error_str = str(error)
    return "404" in error_str or "NotFound" in error_str


class KubernetesGVisorBackend:
    """Execution backend that runs sessions in gVisor-secured Kubernetes Pods."""

    DEFAULT_IMAGE = "agui-harness-runner:local"
    POD_PREFIX = "runner"
    DEFAULT_CPU_REQUEST = "100m"
    DEFAULT_CPU_LIMIT = "500m"
    DEFAULT_MEMORY_REQUEST = "128Mi"
    DEFAULT_MEMORY_LIMIT = "512Mi"
    DEFAULT_READINESS_TIMEOUT = 120.0  # seconds
    DEFAULT_READINESS_POLL_INTERVAL = 0.5  # seconds

    def __init__(
        self,
        k8s,
        namespace: str,
        image: str | None = None,
        runtime_class_name: str | None = None,
        cpu_request: str | None = None,
        cpu_limit: str | None = None,
        memory_request: str | None = None,
        memory_limit: str | None = None,
        readiness_timeout: float | None = None,
        readiness_poll_interval: float | None = None
    ):
        # Validate first before setting defaults
        if readiness_timeout is not None and (not isinstance(readiness_timeout, (int, float)) or readiness_timeout <= 0):
            raise ValueError("readiness_timeout must be a positive number")
        if readiness_poll_interval is not None and (not isinstance(readiness_poll_interval, (int, float)) or readiness_poll_interval <= 0):
            raise ValueError("readiness_poll_interval must be a positive number")

        self.k8s = k8s
        self.namespace = namespace
        self.image = image or self.DEFAULT_IMAGE
        self.runtime_class_name = runtime_class_name or "gvisor"
        self.cpu_request = cpu_request or self.DEFAULT_CPU_REQUEST
        self.cpu_limit = cpu_limit or self.DEFAULT_CPU_LIMIT
        self.memory_request = memory_request or self.DEFAULT_MEMORY_REQUEST
        self.memory_limit = memory_limit or self.DEFAULT_MEMORY_LIMIT
        self.readiness_timeout = readiness_timeout or self.DEFAULT_READINESS_TIMEOUT
        self.readiness_poll_interval = readiness_poll_interval or self.DEFAULT_READINESS_POLL_INTERVAL

    def capabilities(self):
        return {Capability.STREAMING, Capability.CANCELLATION}

    def pod_for(self, spec: SessionSpec, name: str, secret_name: str) -> client.V1Pod:
        """Create a Pod specification for the given session."""
        # Validate lease before use
        if not spec.lease:
            raise ValueError("SessionSpec must have a valid lease")

        return client.V1Pod(
            metadata=client.V1ObjectMeta(
                name=name,
                labels={"app": "agui-harness-runner", "thread": _dns_label(spec.thread_id)}
            ),
            spec=client.V1PodSpec(
                runtime_class_name=self.runtime_class_name,
                automount_service_account_token=False,
                containers=[
                    client.V1Container(
                        name="runner",
                        image=self.image,
                        ports=[client.V1ContainerPort(container_port=8080)],
                        resources=client.V1ResourceRequirements(
                            requests={
                                "cpu": self.cpu_request,
                                "memory": self.memory_request
                            },
                            limits={
                                "cpu": self.cpu_limit,
                                "memory": self.memory_limit
                            }
                        ),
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
                            client.V1EnvVar(name="UPSTREAM_BASE_URL", value=spec.lease.endpoint),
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
            string_data={
                "RUNNER_TOKEN": runner_token,
                "UPSTREAM_TOKEN": upstream_token
            }
        )

    async def _wait_for_pod_ip(self, pod_name: str) -> str:
        deadline = asyncio.get_event_loop().time() + self.readiness_timeout
        while asyncio.get_event_loop().time() < deadline:
            pod = await asyncio.to_thread(self.k8s.read_namespaced_pod, pod_name, self.namespace)
            status = pod.status
            if status and status.pod_ip:
                return status.pod_ip
            if status and status.phase in {"Failed", "Succeeded"}:
                raise RuntimeError("EXECUTION_LOST")
            await asyncio.sleep(self.readiness_poll_interval)
        raise RuntimeError("EXECUTION_LOST")

    async def _wait_for_readiness(self, runner_url: str) -> None:
        """Poll /healthz until ready or timeout."""
        deadline = asyncio.get_event_loop().time() + self.readiness_timeout
        last_error = None

        while asyncio.get_event_loop().time() < deadline:
            try:
                async with httpx.AsyncClient(timeout=5.0, trust_env=False) as client_http:
                    # /healthz doesn't require auth per tests
                    response = await client_http.get(f"{runner_url}/healthz")
                    response.raise_for_status()
                    if response.status_code == 200:
                        return
                    # Don't log response body
                    last_error = f"HTTP {response.status_code}"
            except httpx.HTTPError as e:
                # Don't log request/response details
                last_error = type(e).__name__

            await asyncio.sleep(self.readiness_poll_interval)

        # Timeout exceeded
        timeout_msg = f"Readiness timeout after {self.readiness_timeout}s"
        if last_error:
            timeout_msg += f" (last error: {last_error})"
        logger.warning(timeout_msg)
        raise RuntimeError("EXECUTION_LOST")

    async def _stream_ndjson_events(
        self,
        url: str,
        json_payload: Any,
        runner_token: str | None
    ) -> AsyncIterator[EngineEvent]:
        """Shared NDJSON streaming with proper error mapping."""
        if runner_token is None:
            yield EngineEvent("error", {"code": "EXECUTION_LOST", "message": "Missing runner token for authentication"})
            return

        received_approval_request = False

        try:
            async with httpx.AsyncClient(timeout=None, trust_env=False) as client_http, client_http.stream(
                "POST",
                url,
                json=json_payload,
                headers={"Authorization": f"Bearer {runner_token}"}
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if line:
                        data = json.loads(line)
                        event = EngineEvent(data["kind"], data.get("payload", {}))
                        yield event
                        # Only set marker when actual approval_requested is received
                        if event.kind == "approval_requested":
                            received_approval_request = True
                            # Stop streaming after approval_requested - driver pauses for approval
                            return
        except (httpx.HTTPError, json.JSONDecodeError):
            code = "EXECUTION_UNKNOWN" if received_approval_request else "EXECUTION_LOST"
            message = "Execution state is unknown" if received_approval_request else "Runner execution was lost"
            yield EngineEvent("error", {"code": code, "message": message})

    async def ensure_session(self, spec: SessionSpec) -> ExecutionSession:
        """Ensure a session is running, creating Pod and Secret if needed."""
        # Validate lease upfront
        if not spec.lease:
            raise ValueError("SessionSpec must have a valid lease")

        session_id = f"session-{secrets.token_hex(8)}"
        pod_name = f"{self.POD_PREFIX}-{_dns_label(spec.thread_id, 40)}-{secrets.token_hex(4)}"
        secret_name = f"{pod_name}-credentials"

        # Generate tokens
        runner_token = secrets.token_urlsafe(32)
        upstream_token = spec.lease.token

        secret_created = False
        pod_created = False

        try:
            # Create Secret first
            secret = self.secret_for(spec, secret_name, runner_token, upstream_token)
            self.k8s.create_namespaced_secret(self.namespace, secret)
            secret_created = True

            # Create Pod
            pod = self.pod_for(spec, pod_name, secret_name)
            self.k8s.create_namespaced_pod(self.namespace, pod)
            pod_created = True

            pod_ip = await self._wait_for_pod_ip(pod_name)
            runner_url = f"http://{pod_ip}:8080"

            await self._wait_for_readiness(runner_url)

            return ExecutionSession(
                id=session_id,
                backend_ref=pod_name,
                native_session_ref=spec.native_session_ref,
                runner_url=runner_url,
                runner_token=runner_token,
                spec=spec
            )
        except Exception:
            # Catch all exceptions from external Kubernetes client to ensure proper cleanup
            try:
                if pod_created:
                    try:
                        self.k8s.delete_namespaced_pod(pod_name, self.namespace)
                    except Exception as e:  # noqa: BLE001
                        if not _is_not_found(e):
                            logger.warning("Pod cleanup failed after partial creation: %s", type(e).__name__)
                if secret_created:
                    try:
                        self.k8s.delete_namespaced_secret(secret_name, self.namespace)
                    except Exception as e:  # noqa: BLE001
                        if not _is_not_found(e):
                            logger.warning("Secret cleanup failed after partial creation: %s", type(e).__name__)
            except Exception:  # noqa: BLE001,S110
                # Don't let cleanup errors mask original error
                pass
            raise

    async def start_run(self, session: ExecutionSession, command) -> AsyncIterator[EngineEvent]:
        """Start a run and stream events from the runner."""
        url = f"{session.runner_url}/internal/runs"
        payload = {
            "run_id": command.run_id,
            "prompt": command.prompt,
            "native_session_ref": command.native_session_ref
        }
        async for event in self._stream_ndjson_events(url, payload, session.runner_token):
            yield event

    async def resume_run(self, session: ExecutionSession, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resume a run with approval decisions."""
        url = f"{session.runner_url}/internal/runs/{run_id}/approvals"
        payload = [
            {
                "interrupt_id": d.interrupt_id,
                "status": d.status,
                "approved": d.approved,
                "message": d.message
            }
            for d in decisions
        ]
        async for event in self._stream_ndjson_events(url, payload, session.runner_token):
            yield event

    async def cancel_run(self, session: ExecutionSession, run_id: str) -> None:
        """Cancel a running run."""
        try:
            async with httpx.AsyncClient(timeout=None, trust_env=False) as client_http:
                response = await client_http.post(
                    f"{session.runner_url}/internal/runs/{run_id}/cancel",
                    headers={"Authorization": f"Bearer {session.runner_token}"}
                )
                response.raise_for_status()
        except httpx.HTTPError as e:
            if not _is_not_found(e):
                logger.warning("Cancel failed: %s", type(e).__name__)
                raise

    async def _close_resources(self, pod_name: str, secret_name: str) -> None:
        """Delete Pod and Secret, only ignoring genuine 404s."""
        # Delete Pod
        try:
            self.k8s.delete_namespaced_pod(pod_name, self.namespace)
        except Exception as e:
            if not _is_not_found(e):
                logger.warning("Pod deletion failed for %s: %s", pod_name, type(e).__name__)
                raise

        # Delete Secret
        try:
            self.k8s.delete_namespaced_secret(secret_name, self.namespace)
        except Exception as e:
            if not _is_not_found(e):
                logger.warning("Secret deletion failed for %s: %s", secret_name, type(e).__name__)
                raise

    async def close(self, session: ExecutionSession) -> None:
        """Close the session and clean up resources."""
        pod_name = session.backend_ref
        secret_name = f"{pod_name}-credentials"
        await self._close_resources(pod_name, secret_name)
