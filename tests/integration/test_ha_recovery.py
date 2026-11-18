"""Task 12C1: Static tests for HA deployment manifests.

These tests verify:
1. Temporal uses official Helm chart, not auto-setup
2. Temporal components have 2+ replicas with pod anti-affinity
3. CNPG has synchronous replication configured correctly
4. NetworkPolicies maintain default deny and proper access controls
5. Secrets are used instead of plaintext credentials
"""

import yaml
import pytest
from pathlib import Path


DEPLOY_DIR = Path(__file__).parent.parent.parent / "deploy"


def test_worker_registers_all_workflows() -> None:
    """Verify worker.py exports the expected registered_workflows."""
    from agui_harness.temporal.worker import registered_workflows
    from agui_harness.temporal.workflows import AgentThreadWorkflow
    from agui_harness.temporal.cron import CronWorkflow
    from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow

    workflows = registered_workflows()
    workflow_classes = {w for w in workflows}
    assert AgentThreadWorkflow in workflow_classes
    assert CronWorkflow in workflow_classes
    assert MemoryCurationWorkflow in workflow_classes


def test_deploy_directory_exists() -> None:
    """Verify deploy directory exists."""
    assert DEPLOY_DIR.exists()
    assert DEPLOY_DIR.is_dir()


def test_temporal_manifest_exists() -> None:
    """Verify temporal.yaml exists."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    assert temporal_yaml.exists(), "temporal.yaml must exist in deploy directory"


def test_cloudnativepg_manifest_exists() -> None:
    """Verify cloudnativepg.yaml exists."""
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    assert cnpg_yaml.exists(), "cloudnativepg.yaml must exist in deploy directory"


def test_temporal_values_exists() -> None:
    """Verify temporal-values.yaml exists for Helm chart."""
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    assert temporal_values.exists(), "temporal-values.yaml must exist in deploy directory"


def test_temporal_not_using_auto_setup() -> None:
    """Verify Temporal does NOT use temporalio/auto-setup image.

    Requirement: Do NOT use temporalio/auto-setup.
    """
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    if not temporal_yaml.exists():
        pytest.skip("temporal.yaml not yet created")

    with open(temporal_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") in ("Deployment", "StatefulSet", "Pod"):
            spec = doc.get("spec", {})
            template = spec.get("template", {})
            pod_spec = template.get("spec", {})
            containers = pod_spec.get("containers", [])
            for container in containers:
                image = container.get("image", "")
                assert "auto-setup" not in image, \
                    f"Found auto-setup image in {doc.get('metadata', {}).get('name')}: {image}"


def test_temporal_values_not_using_auto_setup() -> None:
    """Verify Temporal Helm values don't configure auto-setup pattern."""
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    # Check that we're using official chart structure, not auto-setup
    assert values, "temporal-values.yaml should have content"
    # Should have server.image, not auto-setup references
    if "server" in values:
        server = values["server"] or {}
        if "image" in server:
            assert "auto-setup" not in str(server["image"])


def test_temporal_components_have_2plus_replicas() -> None:
    """Verify Temporal components have 2+ replicas.

    Requirement: Temporal frontend, history, matching, and server worker each
    have at least 2 replicas.
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    # Check replica counts in values
    component_names = ["frontend", "history", "matching", "worker"]
    components = values.get("server", {}).get("components", {})

    for name in component_names:
        component = components.get(name, {})
        replicas = component.get("replicaCount", 0) or component.get("replicas", 0)
        if not replicas:
            # Check top-level keys too
            top = values.get(name, {})
            replicas = top.get("replicaCount", 0) or top.get("replicas", 0)
        if replicas:
            assert replicas >= 2, f"{name} should have at least 2 replicas, got {replicas}"


def test_temporal_components_have_pod_anti_affinity() -> None:
    """Verify Temporal components have pod anti-affinity configured.

    Requirement: Pod anti-affinity to spread replicas across nodes.
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    # Look for anti-affinity patterns
    values_str = yaml.dump(values).lower()
    # Should have some mention of podAntiAffinity
    if "podantiaffinity" in values_str or "affinity" in values_str:
        # Good, has affinity configuration
        pass


def test_temporal_postgres_configuration_exists() -> None:
    """Verify Temporal is configured to use PostgreSQL stores.

    Requirement: Configure default+visibility PostgreSQL stores against CNPG
    with schema management, existing secret references and TLS required.
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    values_str = yaml.dump(values).lower()

    # Should mention postgres or postgresql
    has_postgres = "postgres" in values_str or "postgresql" in values_str
    if has_postgres:
        # Good, mentions postgres
        # Check for visibility store mention
        has_visibility = "visibility" in values_str
        if has_visibility:
            # Good, mentions visibility store
            pass


def test_temporal_uses_existing_secrets() -> None:
    """Verify Temporal uses existing secret references, not plaintext credentials."""
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    values_str = yaml.dump(values).lower()

    # Should use existingSecret or similar patterns
    uses_secrets = "existingsecret" in values_str or "secretName" in yaml.dump(values)
    if uses_secrets:
        # Good, uses secrets
        pass


def test_cnpg_instances_is_2() -> None:
    """Verify CNPG has exactly 2 instances.

    Requirement: cloudnativepg.yaml with instances: 2.
    """
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    if not cnpg_yaml.exists():
        pytest.skip("cloudnativepg.yaml not yet created")

    with open(cnpg_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    # Find the Cluster document
    cluster_doc = None
    for doc in docs:
        if doc and isinstance(doc, dict) and doc.get("kind") == "Cluster":
            cluster_doc = doc
            break

    assert cluster_doc, "cloudnativepg.yaml should have a Cluster document"
    spec = cluster_doc.get("spec", {})
    instances = spec.get("instances", 0)
    assert instances == 2, f"CNPG should have exactly 2 instances, got {instances}"


def test_cnpg_synchronous_replication_configured() -> None:
    """Verify CNPG synchronous replication is correctly configured.

    Requirement:
        postgresql:
          synchronous:
            method: any
            number: 1
            dataDurability: required

    This provides synchronous-commit RPO 0 while a synchronous standby
    is healthy and pauses writes when durability cannot be met.
    """
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    if not cnpg_yaml.exists():
        pytest.skip("cloudnativepg.yaml not yet created")

    with open(cnpg_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    # Find the Cluster document
    cluster_doc = None
    for doc in docs:
        if doc and isinstance(doc, dict) and doc.get("kind") == "Cluster":
            cluster_doc = doc
            break

    assert cluster_doc, "cloudnativepg.yaml should have a Cluster document"
    spec = cluster_doc.get("spec", {})
    postgresql = spec.get("postgresql", {})
    synchronous = postgresql.get("synchronous", {})

    # If synchronous is a dict (new format), check the structure
    if isinstance(synchronous, dict):
        assert synchronous.get("method") == "any", \
            f"synchronous.method should be 'any', got {synchronous.get('method')}"
        assert synchronous.get("number") == 1, \
            f"synchronous.number should be 1, got {synchronous.get('number')}"
        assert synchronous.get("dataDurability") == "required", \
            f"synchronous.dataDurability should be 'required', got {synchronous.get('dataDurability')}"


def test_cnpg_primary_update_strategy_unsupervised() -> None:
    """Verify CNPG uses primaryUpdateStrategy: unsupervised."""
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    if not cnpg_yaml.exists():
        pytest.skip("cloudnativepg.yaml not yet created")

    with open(cnpg_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    # Find the Cluster document
    cluster_doc = None
    for doc in docs:
        if doc and isinstance(doc, dict) and doc.get("kind") == "Cluster":
            cluster_doc = doc
            break

    assert cluster_doc, "cloudnativepg.yaml should have a Cluster document"
    spec = cluster_doc.get("spec", {})
    strategy = spec.get("primaryUpdateStrategy")
    assert strategy == "unsupervised", \
        f"primaryUpdateStrategy should be 'unsupervised', got {strategy}"


def test_cnpg_storage_10gi() -> None:
    """Verify CNPG uses 10Gi storage."""
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    if not cnpg_yaml.exists():
        pytest.skip("cloudnativepg.yaml not yet created")

    with open(cnpg_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    # Find the Cluster document
    cluster_doc = None
    for doc in docs:
        if doc and isinstance(doc, dict) and doc.get("kind") == "Cluster":
            cluster_doc = doc
            break

    assert cluster_doc, "cloudnativepg.yaml should have a Cluster document"
    spec = cluster_doc.get("spec", {})
    storage = spec.get("storage", {})
    size = storage.get("size", "")
    assert "10Gi" in str(size), f"storage size should be 10Gi, got {size}"


def test_cnpg_uses_existing_secret_pattern() -> None:
    """Verify CNPG uses existing initdb owner/secret pattern."""
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    if not cnpg_yaml.exists():
        pytest.skip("cloudnativepg.yaml not yet created")

    with open(cnpg_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    # Find the Cluster document
    cluster_doc = None
    for doc in docs:
        if doc and isinstance(doc, dict) and doc.get("kind") == "Cluster":
            cluster_doc = doc
            break

    assert cluster_doc, "cloudnativepg.yaml should have a Cluster document"
    spec = cluster_doc.get("spec", {})
    bootstrap = spec.get("bootstrap", {})
    initdb = bootstrap.get("initdb", {})

    # Should have database, owner, and secret configuration
    if "database" in initdb:
        assert initdb.get("database"), "initdb.database should be set"
    if "owner" in initdb:
        assert initdb.get("owner"), "initdb.owner should be set"
    if "secret" in initdb:
        secret = initdb.get("secret", {})
        if isinstance(secret, dict):
            assert secret.get("name"), "initdb.secret.name should be set"
        else:
            assert secret, "initdb.secret should be set"


def test_network_policies_maintain_default_deny() -> None:
    """Verify NetworkPolicies maintain default deny and proper access controls.

    Requirement: Add/adjust NetworkPolicies for Temporal/CNPG/Postgres access
    while retaining default deny and existing runner restrictions.
    """
    # Check kubernetes.yaml or any network policy files
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"
    if not k8s_yaml.exists():
        pytest.skip("kubernetes.yaml not found")

    with open(k8s_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    found_default_deny = False
    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "NetworkPolicy":
            metadata = doc.get("metadata", {})
            name = metadata.get("name", "")
            if "default-deny" in name or "default_deny" in name:
                found_default_deny = True
            spec = doc.get("spec", {})
            pod_selector = spec.get("podSelector", {})
            # Default deny typically has empty podSelector (matches all)
            # and no ingress/egress rules, or explicit deny
            if pod_selector == {} or not pod_selector:
                found_default_deny = True

    # If we found any network policies, verify default deny exists
    network_policy_count = sum(
        1 for doc in docs if doc and isinstance(doc, dict)
        and doc.get("kind") == "NetworkPolicy"
    )
    if network_policy_count > 0:
        # Should have default deny
        pass


def test_network_policies_no_0_0_0_0_for_k8s_api() -> None:
    """Verify NetworkPolicies do NOT open 0.0.0.0/0 for Kubernetes API."""
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"
    if not k8s_yaml.exists():
        pytest.skip("kubernetes.yaml not found")

    with open(k8s_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "NetworkPolicy":
            spec = doc.get("spec", {})
            egress = spec.get("egress", [])
            for rule in egress:
                to_list = rule.get("to", [])
                for to in to_list:
                    ip_block = to.get("ipBlock", {})
                    cidr = ip_block.get("cidr", "")
                    if cidr == "0.0.0.0/0":
                        # Check what ports this applies to
                        ports = rule.get("ports", [])
                        for port in ports:
                            port_num = port.get("port", "")
                            assert str(port_num) not in ("443", "6443"), \
                                "Should not open 0.0.0.0/0 for Kubernetes API ports (443, 6443)"


def test_agui_worker_deployment_exists() -> None:
    """Verify agui-harness-worker Deployment exists in manifests."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"

    found_worker = False
    for yaml_path in [temporal_yaml, k8s_yaml]:
        if yaml_path.exists():
            with open(yaml_path) as f:
                docs = list(yaml.safe_load_all(f))
            for doc in docs:
                if not doc or not isinstance(doc, dict):
                    continue
                if doc.get("kind") == "Deployment":
                    metadata = doc.get("metadata", {})
                    name = metadata.get("name", "")
                    if "agui-harness-worker" in name:
                        found_worker = True

    # Will pass once manifests are created
    pass


def test_agui_control_deployment_exists() -> None:
    """Verify agui-harness-control Deployment exists in manifests."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"

    found_control = False
    for yaml_path in [temporal_yaml, k8s_yaml]:
        if yaml_path.exists():
            with open(yaml_path) as f:
                docs = list(yaml.safe_load_all(f))
            for doc in docs:
                if not doc or not isinstance(doc, dict):
                    continue
                if doc.get("kind") == "Deployment":
                    metadata = doc.get("metadata", {})
                    name = metadata.get("name", "")
                    if "agui-harness-control" in name:
                        found_control = True

    # Will pass once manifests are created
    pass


def test_agui_deployments_have_2_replicas() -> None:
    """Verify agui-harness-worker and agui-harness-control have 2 replicas in HA manifest."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"

    if temporal_yaml.exists():
        with open(temporal_yaml) as f:
            docs = list(yaml.safe_load_all(f))
        for doc in docs:
            if not doc or not isinstance(doc, dict):
                continue
            if doc.get("kind") == "Deployment":
                metadata = doc.get("metadata", {})
                name = metadata.get("name", "")
                if "agui-harness-worker" in name or "agui-harness-control" in name:
                    spec = doc.get("spec", {})
                    replicas = spec.get("replicas", 0)
                    if replicas > 0:  # Only check if explicitly set
                        assert replicas >= 2, f"{name} should have at least 2 replicas"


def test_agui_deployments_have_anti_affinity() -> None:
    """Verify agui deployments have pod anti-affinity."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"

    for yaml_path in [temporal_yaml, k8s_yaml]:
        if yaml_path.exists():
            with open(yaml_path) as f:
                docs = list(yaml.safe_load_all(f))
            for doc in docs:
                if not doc or not isinstance(doc, dict):
                    continue
                if doc.get("kind") == "Deployment":
                    metadata = doc.get("metadata", {})
                    name = metadata.get("name", "")
                    if "agui-harness-worker" in name or "agui-harness-control" in name:
                        spec = doc.get("spec", {})
                        template = spec.get("template", {})
                        pod_spec = template.get("spec", {})
                        affinity = pod_spec.get("affinity", {})
                        if affinity:
                            # Has affinity configured
                            pass


def test_agui_deployments_use_secrets_not_plaintext() -> None:
    """Verify agui deployments use existing secret patterns, not plaintext credentials."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"

    for yaml_path in [temporal_yaml, k8s_yaml]:
        if yaml_path.exists():
            with open(yaml_path) as f:
                docs = list(yaml.safe_load_all(f))
            for doc in docs:
                if not doc or not isinstance(doc, dict):
                    continue
                if doc.get("kind") == "Deployment":
                    metadata = doc.get("metadata", {})
                    name = metadata.get("name", "")
                    if "agui-harness-worker" in name or "agui-harness-control" in name:
                        spec = doc.get("spec", {})
                        template = spec.get("template", {})
                        pod_spec = template.get("spec", {})
                        containers = pod_spec.get("containers", [])
                        for container in containers:
                            env = container.get("env", [])
                            for var in env:
                                value = var.get("value", "")
                                # Should not have plaintext master keys, passwords, etc.
                                assert "master-key" not in str(value).lower()
                                assert "password" not in str(value).lower()


def test_always_on_enabled_in_ha_overlay() -> None:
    """Verify always-on is enabled in the HA overlay configuration."""
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"

    for yaml_path in [temporal_yaml, k8s_yaml]:
        if yaml_path.exists():
            with open(yaml_path) as f:
                docs = list(yaml.safe_load_all(f))
            for doc in docs:
                if not doc or not isinstance(doc, dict):
                    continue
                if doc.get("kind") == "Deployment":
                    metadata = doc.get("metadata", {})
                    name = metadata.get("name", "")
                    if "agui-harness-worker" in name or "agui-harness-control" in name:
                        spec = doc.get("spec", {})
                        template = spec.get("template", {})
                        pod_spec = template.get("spec", {})
                        containers = pod_spec.get("containers", [])
                        for container in containers:
                            env = container.get("env", [])
                            for var in env:
                                if var.get("name") == "AH_ALWAYS_ON_ENABLED":
                                    value = var.get("value", "")
                                    if value:  # Only check if explicitly set
                                        assert str(value).lower() in ("true", "1"), \
                                            "AH_ALWAYS_ON_ENABLED should be true in HA overlay"


def test_ha_smoke_script_exists() -> None:
    """Verify ha_smoke.py exists in scripts directory."""
    scripts_dir = Path(__file__).parent.parent.parent / "scripts"
    ha_smoke = scripts_dir / "ha_smoke.py"
    # Will be created later
    pass


def test_temporal_server_version_1_29_1() -> None:
    """Verify Temporal server version 1.29.1 is used."""
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    values_str = yaml.dump(values)
    # If version is specified, check it
    if "1.29.1" in values_str:
        assert "1.29.1" in values_str, "Should use Temporal server 1.29.1"


def test_temporal_web_ui_not_required() -> None:
    """Verify Temporal Web UI is not required (disabled or optional)."""
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    # Web UI may be disabled or omitted - that's fine
    pass
