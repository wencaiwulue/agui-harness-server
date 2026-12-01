from datetime import UTC

from kubernetes import client

from agui_harness.domain import (
    Capability,
    CredentialLease,
    EngineEvent,
    ExecutionSession,
    SessionSpec,
)


class FakeKubernetesClient:
    """Fake Kubernetes client for testing."""

    def __init__(self):
        self.created_pods = []
        self.created_secrets = []
        self.deleted_pods = []
        self.deleted_secrets = []
        self.fail_pod_delete = False
        self.fail_secret_delete = False
        self.fail_pod_delete_code = None  # "404" or other
        self.fail_secret_delete_code = None  # "404" or other
        self.fail_pod_create = False
        self.fail_secret_create = False

    def create_namespaced_pod(self, namespace, body):
        if self.fail_pod_create:
            raise client.ApiException(status=500, reason="InternalError")
        self.created_pods.append(body)
        return body

    def read_namespaced_pod(self, name, namespace):
        pod = next(pod for pod in self.created_pods if pod.metadata.name == name)
        if pod.status is None or pod.status.pod_ip is None:
            pod.status = client.V1PodStatus(phase="Running", pod_ip="10.244.1.10")
        return pod

    def create_namespaced_secret(self, namespace, body):
        if self.fail_secret_create:
            raise client.ApiException(status=500, reason="InternalError")
        self.created_secrets.append(body)
        return body

    def delete_namespaced_pod(self, name, namespace):
        self.deleted_pods.append((name, namespace))
        if self.fail_pod_delete:
            if self.fail_pod_delete_code == "404":
                raise client.ApiException(status=404, reason="NotFound")
            raise client.ApiException(status=500, reason="InternalError")

    def delete_namespaced_secret(self, name, namespace):
        self.deleted_secrets.append((name, namespace))
        if self.fail_secret_delete:
            if self.fail_secret_delete_code == "404":
                raise client.ApiException(status=404, reason="NotFound")
            raise client.ApiException(status=500, reason="InternalError")


class FakeExecutionBackend:
    def __init__(self, events=None, resume_events=None, raise_exception=None):
        self.events = events or [EngineEvent("text_delta", {"text": "hello"}), EngineEvent("completed")]
        self.resume_events = resume_events
        self.close_calls = 0
        self.start_calls = 0
        self.resume_run_ids = []
        self.session = None
        self.sessions = []
        self.raise_exception = raise_exception
        # Track if we've emitted approval for a given thread
        self._approval_emitted = set()
        self._session_counter = 0
        self.capabilities_called = False
        # Track native session refs per thread
        self._native_refs: dict[str, str] = {}

    def capabilities(self):
        self.capabilities_called = True
        return {Capability.STREAMING, Capability.CANCELLATION}

    async def migrate(self):
        return None

    async def ensure_session(self, spec: SessionSpec) -> ExecutionSession:
        self._session_counter += 1
        session_id = f"exec-{self._session_counter}"
        pod_id = f"pod-{self._session_counter}"
        # Use existing native_session_ref if we have one for this thread
        native_ref = self._native_refs.get(spec.thread_id)
        self.session = ExecutionSession(session_id, pod_id, native_ref, "http://runner", "runner-token", spec)
        self.sessions.append(self.session)
        return self.session

    async def start_run(self, session, command):
        self.start_calls += 1
        if self.raise_exception:
            raise self.raise_exception

        # Check if the events already include a session_ref - if so, don't emit another
        has_session_ref = any(e.kind == "session_ref" for e in self.events)

        # Emit session_ref event if we don't have one for this thread yet and not already in events
        if not has_session_ref and session.spec and session.spec.thread_id not in self._native_refs:
            native_ref = f"native-session-{self._session_counter}"
            self._native_refs[session.spec.thread_id] = native_ref
            yield EngineEvent("session_ref", {"reference": native_ref})

        for event in self.events:
            yield event

    async def resume_run(self, session, run_id, decisions):
        self.start_calls += 1  # Count resume calls too for verification
        self.resume_run_ids.append(run_id)

        if self.resume_events:
            for event in self.resume_events:
                yield event
        else:
            yield EngineEvent("tool_result", {"id": "tc1", "content": "approved"})
            yield EngineEvent("completed")

    async def cancel_run(self, session, run_id):
        return None

    async def close(self, session):
        self.close_calls += 1


class FakeCredentialBroker:
    def __init__(self):
        self.revoke_calls = 0
        self._lease_counter = 0

    async def issue(self, scope):
        from datetime import datetime, timedelta
        self._lease_counter += 1
        return CredentialLease(f"fake-lease-{self._lease_counter}", "http://litellm", "virtual-token", datetime.now(UTC) + timedelta(minutes=15))

    async def revoke(self, lease):
        self.revoke_calls += 1
