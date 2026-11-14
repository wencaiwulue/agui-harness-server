import pytest
from agui_harness.domain import Capability


@pytest.mark.asyncio
async def test_pod_uses_gvisor_and_never_contains_upstream_key(backend, session_spec):
    session = await backend.ensure_session(session_spec)
    pod = backend.k8s.created_pods[0]
    assert pod.spec.runtime_class_name == "gvisor"
    assert pod.spec.automount_service_account_token is False
    assert pod.spec.containers[0].security_context.allow_privilege_escalation is False
    assert pod.spec.containers[0].security_context.read_only_root_filesystem is True
    env_names = [env.name for env in pod.spec.containers[0].env]
    assert "DEEPSEEK_API_KEY" not in env_names
    # Verify secrets are referenced via value_from, not hardcoded
    for env in pod.spec.containers[0].env:
        if env.name in ("RUNNER_TOKEN", "UPSTREAM_TOKEN"):
            assert env.value is None
            assert env.value_from is not None
            assert env.value_from.secret_key_ref.name.endswith("-credentials")


@pytest.mark.asyncio
async def test_secret_only_contains_needed_tokens(backend, session_spec):
    await backend.ensure_session(session_spec)
    secret = backend.k8s.created_secrets[0]
    assert "RUNNER_TOKEN" in secret.data
    assert "UPSTREAM_TOKEN" in secret.data
    # No other keys allowed
    assert len(secret.data) == 2


@pytest.mark.asyncio
async def test_pod_has_required_environment_variables(backend, session_spec):
    await backend.ensure_session(session_spec)
    pod = backend.k8s.created_pods[0]
    env_names = [env.name for env in pod.spec.containers[0].env]
    required = {
        "RUNNER_TOKEN", "UPSTREAM_TOKEN", "UPSTREAM_BASE_URL",
        "AH_THREAD_ID", "AH_USER_ID", "AH_ENGINE", "AH_WORKSPACE_PATH",
        "AH_HOME_PATH", "AH_PVC_NAME", "AH_MODEL"
    }
    assert required.issubset(env_names)


@pytest.mark.asyncio
async def test_pod_has_security_context_constraints(backend, session_spec):
    await backend.ensure_session(session_spec)
    pod = backend.k8s.created_pods[0]
    sc = pod.spec.containers[0].security_context
    assert sc.capabilities.drop == ["ALL"]
    assert sc.seccomp_profile.type == "RuntimeDefault"


@pytest.mark.asyncio
async def test_pod_mounts_user_pvc(backend, session_spec):
    await backend.ensure_session(session_spec)
    pod = backend.k8s.created_pods[0]
    volume_mounts = pod.spec.containers[0].volume_mounts
    mount_paths = [vm.mount_path for vm in volume_mounts]
    assert "/workspaces" in mount_paths
    assert "/home/harness" in mount_paths
    # Verify PVC is referenced correctly
    pvc_volume = next(v for v in pod.spec.volumes if v.name == "user-data")
    assert pvc_volume.persistent_volume_claim.claim_name == session_spec.pvc_name


@pytest.mark.asyncio
async def test_close_deletes_pod_and_secret_idempotently(backend, session_spec):
    session = await backend.ensure_session(session_spec)
    await backend.close(session)
    await backend.close(session)  # Should not raise
    # The fake will record both calls, but the names should be the same
    pod_names = [name for name, _ in backend.k8s.deleted_pods]
    secret_names = [name for name, _ in backend.k8s.deleted_secrets]
    assert len(set(pod_names)) == 1
    assert len(set(secret_names)) == 1


@pytest.mark.asyncio
async def test_capabilities_report_streaming_and_cancellation(backend):
    capabilities = backend.capabilities()
    assert Capability.STREAMING in capabilities
    assert Capability.CANCELLATION in capabilities


def test_pod_creation_sets_correct_labels(backend, session_spec):
    """Test that pod labels are set correctly for identification."""
    # This test is sync since it just tests the pod_for method directly
    pod = backend.pod_for(session_spec, "test-pod", "test-secret")
    assert pod.metadata.labels["app"] == "agui-harness-runner"
    assert pod.metadata.labels["thread"] == session_spec.thread_id

