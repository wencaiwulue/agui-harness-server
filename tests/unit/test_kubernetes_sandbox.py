from agui_harness.execution.kubernetes_sandbox import KubernetesSandboxBackend
from agui_harness.testing.fakes import FakeKubernetesClient


def test_sandbox_pod_has_no_model_credentials_and_only_user_workspace(session_spec):
    backend = KubernetesSandboxBackend(FakeKubernetesClient(), namespace="test")
    pod = backend.pod_for(session_spec, "sandbox-thread-1", "sandbox-credentials")
    assert backend.POD_PREFIX == "sandbox"
    assert backend.image == "agui-harness-sandbox:local"
    assert pod.spec.runtime_class_name == "gvisor"
    assert pod.spec.automount_service_account_token is False
    assert pod.metadata.labels["app"] == "agui-harness-sandbox"
    container = pod.spec.containers[0]
    assert container.name == "sandbox"
    assert container.security_context.read_only_root_filesystem is True
    assert container.security_context.capabilities.drop == ["ALL"]
    assert container.security_context.seccomp_profile.type == "RuntimeDefault"
    assert [mount.mount_path for mount in container.volume_mounts] == ["/workspaces"]
    assert pod.spec.volumes[0].persistent_volume_claim.claim_name == session_spec.pvc_name

    environment = {item.name: item.value for item in container.env}
    assert environment["AH_WORKSPACE_PATH"] == session_spec.workspace_path
    assert environment["AH_WORKSPACE_LEASE"] == session_spec.lease.provider_ref
    assert environment["AH_FENCING_GENERATION"] == session_spec.generation
    assert not any(name in environment for name in ("UPSTREAM_TOKEN", "UPSTREAM_BASE_URL", "AH_MODEL", "ANTHROPIC_AUTH_TOKEN"))
    token = container.env[0]
    assert token.name == "SANDBOX_TOKEN"
    assert token.value_from.secret_key_ref.key == "SANDBOX_TOKEN"

    secret = backend.secret_for(session_spec, "sandbox-credentials", "internal-token", "must-not-leak")
    assert secret.string_data == {"SANDBOX_TOKEN": "internal-token"}
    assert "must-not-leak" not in str(secret)
