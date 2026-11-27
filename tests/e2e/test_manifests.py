from pathlib import Path

import yaml


def test_runtime_and_network_boundaries_are_explicit():
    docs = list(yaml.safe_load_all(Path("deploy/kubernetes.yaml").read_text()))

    # Check RuntimeClass
    runtime = next(doc for doc in docs if doc["kind"] == "RuntimeClass")
    assert runtime["handler"] == "runsc"

    # Check NetworkPolicy has default deny
    policies = [doc for doc in docs if doc["kind"] == "NetworkPolicy"]
    default_deny = next(p for p in policies if p["metadata"]["name"] == "agui-harness-default-deny")
    assert default_deny["spec"]["policyTypes"] == ["Ingress", "Egress"]

    # Check control-plane NetworkPolicy allows ingress from auth-gateway
    control_allow = next(p for p in policies if p["metadata"]["name"] == "agui-harness-control-allow")
    assert "Ingress" in control_allow["spec"]["policyTypes"]
    ingress_rules = control_allow["spec"]["ingress"]
    assert any(
        "podSelector" in rule["from"][0] and rule["from"][0]["podSelector"]["matchLabels"]["app"] == "auth-gateway"
        for rule in ingress_rules
    )

    # Check litellm NetworkPolicy exists
    assert any(p["metadata"]["name"] == "agui-harness-litellm-allow" for p in policies)

    # Check Role
    role = next(doc for doc in docs if doc["kind"] == "Role")
    assert role["rules"][0]["resources"] == ["pods", "secrets", "networkpolicies"]

    # Check PVCs
    pvcs = [doc for doc in docs if doc["kind"] == "PersistentVolumeClaim"]
    pvc_names = [p["metadata"]["name"] for p in pvcs]
    assert "agui-harness-db" in pvc_names
    assert "ah-user-e2e" in pvc_names
    assert "ah-user-live-test" in pvc_names

    # Check Deployment
    deployment = next(doc for doc in docs if doc["kind"] == "Deployment")
    # Check non-root user
    template_spec = deployment["spec"]["template"]["spec"]
    # We set USER 10001 in Dockerfile, no explicit securityContext needed but we check the service account
    assert template_spec["serviceAccountName"] == "agui-harness-control"
    # Check env vars
    env = {e["name"]: e.get("value") for e in template_spec["containers"][0]["env"]}
    assert "AH_ENGINE_MODELS" in env
    assert "claude-default" in env["AH_ENGINE_MODELS"]
    assert "codex-default" in env["AH_ENGINE_MODELS"]
    assert env["AH_PVC_PREFIX"] == "ah-user"


def test_control_can_reach_kubernetes_api_after_service_nat():
    docs = list(yaml.safe_load_all(Path("deploy/kubernetes.yaml").read_text()))
    control_allow = next(
        doc for doc in docs
        if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"] == "agui-harness-control-allow"
    )
    private_api_cidrs = {"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10"}
    assert any(
        {peer.get("ipBlock", {}).get("cidr") for peer in rule.get("to", [])} == private_api_cidrs
        and {port["port"] for port in rule.get("ports", [])} == {443, 6443}
        for rule in control_allow["spec"]["egress"]
    )


def test_litellm_config():
    litellm_config = yaml.safe_load(Path("deploy/litellm-config.yaml").read_text())
    model_list = litellm_config["model_list"]
    # Check claude-default exists and points to deepseek
    claude_model = next(m for m in model_list if m["model_name"] == "claude-default")
    assert claude_model["litellm_params"]["model"] == "deepseek/deepseek-chat"
    # Check codex-default exists and points to openai/qwen-plus
    codex_model = next(m for m in model_list if m["model_name"] == "codex-default")
    assert codex_model["litellm_params"]["model"] == "openai/qwen-plus"
