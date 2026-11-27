"""
Test CNPG selector in HA smoke script uses correct labels.
Regression test for: cnpg.io/role=primary -> cnpg.io/instanceRole=primary
"""
import os
import subprocess

# Import the script module
import sys
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'scripts'))
import ha_smoke


def test_cnpg_failover_fallback_uses_correct_selector() -> None:
    """
    Verify cnpg_failover uses the correct label selectors in fallback.
    Regression test: should use cnpg.io/instanceRole=primary (not just cnpg.io/role=primary)
    """
    cluster_name = "test-cluster"
    namespace = "test-namespace"

    # Track the kubectl calls
    kubectl_calls = []

    def mock_subprocess_run(cmd, *args, **kwargs):
        kubectl_calls.append(cmd)
        # Simulate cnpg plugin failure, then pod deletion success
        if cmd[0] == "kubectl" and "cnpg" in cmd:
            return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="cnpg plugin not found")
        elif cmd[0] == "kubectl" and "get" in cmd and "pods" in cmd:
            return subprocess.CompletedProcess(cmd, returncode=0, stdout="test-primary-1", stderr="")
        elif cmd[0] == "kubectl" and "delete" in cmd:
            return subprocess.CompletedProcess(cmd, returncode=0, stdout="deleted pod/test-primary-1", stderr="")
        return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="unknown error")

    with mock.patch("subprocess.run", side_effect=mock_subprocess_run):
        result = ha_smoke.cnpg_failover(cluster_name, namespace)

    # Verify failover was initiated
    assert result is True, f"Expected True, got False. Calls: {kubectl_calls}"

    # Verify we attempted to get pods with correct selectors
    get_pods_calls = [
        call for call in kubectl_calls
        if call[0] == "kubectl" and "get" in call and "pods" in call
    ]

    assert len(get_pods_calls) >= 1, "Expected at least one get pods call"

    # Find the label selector - look for -l in the command
    first_get_call = get_pods_calls[0]
    assert "-l" in first_get_call, f"Expected -l in get pods call: {first_get_call}"
    label_index = first_get_call.index("-l") + 1
    first_label_arg = first_get_call[label_index]
    assert "cnpg.io/instanceRole=primary" in first_label_arg, \
        f"Expected cnpg.io/instanceRole=primary in first selector, got: {first_label_arg}"
    assert "cnpg.io/cluster=test-cluster" in first_label_arg, \
        f"Expected cluster label in selector, got: {first_label_arg}"


def test_get_pods_by_label_safe_arguments() -> None:
    """
    Verify get_pods_by_label uses safe kubectl arguments (no shell, correct order).
    """
    label_selector = "app=test"
    namespace = "test-ns"

    kubectl_calls = []

    def mock_subprocess_run(cmd, *args, **kwargs):
        kubectl_calls.append(cmd)
        # Verify no shell=True
        assert kwargs.get("shell") is False, "shell should always be False"
        # Verify command structure
        assert cmd[0] == "kubectl"
        return subprocess.CompletedProcess(cmd, returncode=0, stdout="pod-1 pod-2", stderr="")

    with mock.patch("subprocess.run", side_effect=mock_subprocess_run):
        result = ha_smoke.get_pods_by_label(label_selector, namespace)

    assert len(kubectl_calls) == 1
    assert result == ["pod-1", "pod-2"]

    # Verify the command was built correctly
    cmd = kubectl_calls[0]
    assert cmd[:4] == ["kubectl", "-n", namespace, "get"]
    assert "pods" in cmd
    assert "-l" in cmd
    assert label_selector in cmd
