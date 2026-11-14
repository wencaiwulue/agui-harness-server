from pathlib import Path
import yaml


def test_runtime_and_network_boundaries_are_explicit():
    docs = list(yaml.safe_load_all(Path("deploy/kubernetes.yaml").read_text()))
    runtime = next(doc for doc in docs if doc["kind"] == "RuntimeClass")
    assert runtime["handler"] == "runsc"
    policies = [doc for doc in docs if doc["kind"] == "NetworkPolicy"]
    assert any(policy["spec"]["policyTypes"] == ["Ingress", "Egress"] for policy in policies)
    role = next(doc for doc in docs if doc["kind"] == "Role")
    assert role["rules"][0]["resources"] == ["pods", "secrets", "networkpolicies"]
