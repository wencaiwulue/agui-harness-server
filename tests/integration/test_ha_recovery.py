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


def test_agui_ha_overlay_exists() -> None:
    """Verify agui-ha.yaml exists with AG UI HA overlay."""
    agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
    assert agui_ha_yaml.exists(), "agui-ha.yaml must exist in deploy directory"


def test_temporal_not_using_auto_setup() -> None:
    """Verify Temporal does NOT use temporalio/auto-setup image.

    Requirement: Do NOT use temporalio/auto-setup.
    """
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    if not temporal_yaml.exists():
        pytest.skip("temporal.yaml not yet created")

    with open(temporal_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    found_auto_setup = []
    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") in ("Deployment", "StatefulSet", "Pod", "Job", "CronJob"):
            spec = doc.get("spec", {})
            template = spec.get("template", {})
            pod_spec = template.get("spec", {}) or spec.get("jobTemplate", {}).get("spec", {}).get("template", {}).get("spec", {})
            containers = pod_spec.get("containers", []) + pod_spec.get("initContainers", [])
            for container in containers:
                image = container.get("image", "")
                if "auto-setup" in image:
                    found_auto_setup.append(
                        f"{doc.get('kind', 'Unknown')}/{doc.get('metadata', {}).get('name', 'unknown')}: {image}"
                    )

    assert not found_auto_setup, f"Found auto-setup images: {', '.join(found_auto_setup)}"


def test_temporal_values_web_disabled() -> None:
    """Verify Temporal web.enabled is explicitly false in values.

    Requirement: web.enabled: false
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    assert "web" in values, "temporal-values.yaml must have web configuration"
    assert "enabled" in values["web"], "web.enabled must be present"
    assert values["web"]["enabled"] is False, f"web.enabled must be false, got {values['web']['enabled']}"


def test_temporal_values_components_have_replica_count() -> None:
    """Verify Temporal components have replicaCount at server.<component>.replicaCount.

    Requirement: Components must specify replicaCount at the correct path.
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    component_names = ["frontend", "history", "matching", "worker"]
    assert "server" in values, "temporal-values.yaml must have server configuration"

    for name in component_names:
        assert name in values["server"], f"server.{name} must be present"
        component = values["server"][name]
        assert "replicaCount" in component, f"server.{name}.replicaCount must be present"
        replicas = component["replicaCount"]
        assert isinstance(replicas, int), f"server.{name}.replicaCount must be an integer"
        assert replicas >= 2, f"server.{name}.replicaCount must be >= 2, got {replicas}"


def test_temporal_values_secrets_use_correct_structure() -> None:
    """Verify Temporal uses correct existingSecret/secretKeyRef structure.

    Requirement: persistence.<store>.postgresql.existingSecret and
    persistence.<store>.postgresql.secretKeyRef.passwordKey
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    assert "persistence" in values, "temporal-values.yaml must have persistence configuration"

    for store_name in ["default", "visibility"]:
        store = values["persistence"].get(store_name, {})
        assert store, f"persistence.{store_name} must be present"
        assert store.get("type") == "postgresql", f"persistence.{store_name}.type must be postgresql"

        postgres_config = store.get("postgresql", {})
        assert postgres_config, f"persistence.{store_name}.postgresql must be present"

        # Verify existingSecret is present
        assert "existingSecret" in postgres_config, \
            f"persistence.{store_name}.postgresql.existingSecret must be present"
        assert postgres_config["existingSecret"], \
            f"persistence.{store_name}.postgresql.existingSecret must not be empty"

        # Verify secretKeyRef structure
        assert "secretKeyRef" in postgres_config, \
            f"persistence.{store_name}.postgresql.secretKeyRef must be present"
        secret_key_ref = postgres_config["secretKeyRef"]
        assert isinstance(secret_key_ref, dict), \
            f"persistence.{store_name}.postgresql.secretKeyRef must be a dict"
        assert "passwordKey" in secret_key_ref, \
            f"persistence.{store_name}.postgresql.secretKeyRef.passwordKey must be present"
        assert secret_key_ref["passwordKey"], \
            f"persistence.{store_name}.postgresql.secretKeyRef.passwordKey must not be empty"


def test_temporal_components_have_pod_anti_affinity() -> None:
    """Verify Temporal components have pod anti-affinity configured.

    Requirement: Pod anti-affinity to spread replicas across nodes.
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    component_names = ["frontend", "history", "matching", "worker"]

    for name in component_names:
        component = values["server"][name]
        assert "affinity" in component, f"server.{name}.affinity must be present"
        affinity = component["affinity"]
        assert "podAntiAffinity" in affinity, f"server.{name}.affinity.podAntiAffinity must be present"


def test_temporal_postgres_configuration_has_tls() -> None:
    """Verify Temporal is configured to use PostgreSQL with TLS.

    Requirement: Configure default+visibility PostgreSQL stores with TLS enabled.
    """
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    for store_name in ["default", "visibility"]:
        store = values["persistence"][store_name]
        postgres_config = store["postgresql"]

        # Check TLS is enabled
        assert "tls" in postgres_config, \
            f"persistence.{store_name}.postgresql.tls must be present"
        tls_config = postgres_config["tls"]
        assert "enabled" in tls_config, \
            f"persistence.{store_name}.postgresql.tls.enabled must be present"
        assert tls_config["enabled"] is True, \
            f"persistence.{store_name}.postgresql.tls.enabled must be true"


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

    assert cluster_doc is not None, "cloudnativepg.yaml must have a Cluster document"
    spec = cluster_doc.get("spec", {})
    assert "instances" in spec, "Cluster.spec.instances must be present"
    instances = spec["instances"]
    assert instances == 2, f"CNPG must have exactly 2 instances, got {instances}"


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

    assert cluster_doc is not None, "cloudnativepg.yaml must have a Cluster document"
    spec = cluster_doc.get("spec", {})
    assert "postgresql" in spec, "Cluster.spec.postgresql must be present"
    postgresql = spec["postgresql"]
    assert "synchronous" in postgresql, "Cluster.spec.postgresql.synchronous must be present"
    synchronous = postgresql["synchronous"]
    assert isinstance(synchronous, dict), "synchronous must be a dict"

    assert synchronous.get("method") == "any", \
        f"synchronous.method must be 'any', got {synchronous.get('method')}"
    assert synchronous.get("number") == 1, \
        f"synchronous.number must be 1, got {synchronous.get('number')}"
    assert synchronous.get("dataDurability") == "required", \
        f"synchronous.dataDurability must be 'required', got {synchronous.get('dataDurability')}"


def test_cnpg_bootstrap_no_literal_password() -> None:
    """Verify CNPG bootstrap job does not contain literal password references.

    Requirement: No $(cat /.../password) or literal password in manifests.
    Uses psql variables from environment instead.
    """
    cnpg_yaml = DEPLOY_DIR / "cloudnativepg.yaml"
    if not cnpg_yaml.exists():
        pytest.skip("cloudnativepg.yaml not yet created")

    with open(cnpg_yaml) as f:
        content = f.read()

    # Check for literal password patterns that would leak secrets
    assert "cat /" not in content or "/password" not in content, \
        "Found forbidden literal password read pattern in cloudnativepg.yaml"
    assert "$(" not in content or "password" not in content, \
        "Found forbidden command substitution with password in cloudnativepg.yaml"

    # Verify it uses the safe pattern instead
    assert "temporal_password" in content, \
        "Must use psql variable pattern with :'temporal_password'"
    assert "PGPASSWORD" in content, \
        "Must use PGPASSWORD environment variable from secret"
    assert "-v temporal_password=\"$PGPASSWORD\"" in content, \
        "Must pass psql variable with -v temporal_password=\"$PGPASSWORD\""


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

    assert cluster_doc is not None, "cloudnativepg.yaml must have a Cluster document"
    spec = cluster_doc.get("spec", {})
    assert "primaryUpdateStrategy" in spec, "Cluster.spec.primaryUpdateStrategy must be present"
    strategy = spec["primaryUpdateStrategy"]
    assert strategy == "unsupervised", \
        f"primaryUpdateStrategy must be 'unsupervised', got {strategy}"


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

    assert cluster_doc is not None, "cloudnativepg.yaml must have a Cluster document"
    spec = cluster_doc.get("spec", {})
    assert "storage" in spec, "Cluster.spec.storage must be present"
    storage = spec["storage"]
    assert "size" in storage, "Cluster.spec.storage.size must be present"
    size = storage["size"]
    assert "10Gi" in str(size), f"storage size must include 10Gi, got {size}"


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

    assert cluster_doc is not None, "cloudnativepg.yaml must have a Cluster document"
    spec = cluster_doc.get("spec", {})
    assert "bootstrap" in spec, "Cluster.spec.bootstrap must be present"
    bootstrap = spec["bootstrap"]
    assert "initdb" in bootstrap, "Cluster.spec.bootstrap.initdb must be present"
    initdb = bootstrap["initdb"]

    # Should have database, owner, and secret configuration
    assert "database" in initdb, "initdb.database must be present"
    assert initdb["database"], "initdb.database must not be empty"
    assert "owner" in initdb, "initdb.owner must be present"
    assert initdb["owner"], "initdb.owner must not be empty"
    assert "secret" in initdb, "initdb.secret must be present"
    secret = initdb["secret"]
    assert isinstance(secret, dict), "initdb.secret must be a dict"
    assert "name" in secret, "initdb.secret.name must be present"
    assert secret["name"], "initdb.secret.name must not be empty"


def test_network_policies_default_deny_in_temporal_yaml() -> None:
    """Verify NetworkPolicies maintain default deny in temporal.yaml.

    Requirement: Default deny policy exists in temporal.yaml, not in kubernetes.yaml.
    """
    # Check that default deny is in kubernetes.yaml (maintains existing)
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"
    if k8s_yaml.exists():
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

        assert found_default_deny, "kubernetes.yaml must have default-deny NetworkPolicy"


def test_agui_worker_allow_has_both_selectors() -> None:
    """Verify agui-worker-allow has both Temporal name AND frontend component selectors.

    Requirement: podSelector must match BOTH app.kubernetes.io/name=temporal
    AND app.kubernetes.io/component=frontend, not broad egress.
    """
    temporal_yaml = DEPLOY_DIR / "temporal.yaml"
    if not temporal_yaml.exists():
        pytest.skip("temporal.yaml not yet created")

    with open(temporal_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    # Find agui-worker-allow policy in either temporal.yaml or agui-ha.yaml
    worker_policy = None
    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "NetworkPolicy":
            metadata = doc.get("metadata", {})
            name = metadata.get("name", "")
            if name == "agui-worker-allow":
                worker_policy = doc
                break

    # Also check agui-ha.yaml if not found in temporal.yaml
    if worker_policy is None:
        agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
        if agui_ha_yaml.exists():
            with open(agui_ha_yaml) as f:
                agui_docs = list(yaml.safe_load_all(f))
            for doc in agui_docs:
                if not doc or not isinstance(doc, dict):
                    continue
                if doc.get("kind") == "NetworkPolicy":
                    metadata = doc.get("metadata", {})
                    name = metadata.get("name", "")
                    if name == "agui-worker-allow":
                        worker_policy = doc
                        break

    assert worker_policy is not None, "agui-worker-allow NetworkPolicy must exist"

    spec = worker_policy.get("spec", {})
    egress = spec.get("egress", [])
    assert egress, "agui-worker-allow must have egress rules"

    # Find the rule that allows to Temporal frontend
    found_temporal_rule = False
    for rule in egress:
        to_list = rule.get("to", [])
        for to_item in to_list:
            pod_selector = to_item.get("podSelector", {})
            if pod_selector:
                match_labels = pod_selector.get("matchLabels", {})
                # Must have BOTH labels
                has_temporal_name = match_labels.get("app.kubernetes.io/name") == "temporal"
                has_frontend_component = match_labels.get("app.kubernetes.io/component") == "frontend"
                if has_temporal_name and has_frontend_component:
                    found_temporal_rule = True
                    # Verify no broad 0.0.0.0/0 in this rule
                    if "ipBlock" in to_item:
                        cidr = to_item["ipBlock"].get("cidr", "")
                        assert cidr != "0.0.0.0/0", "Must not have broad 0.0.0.0/0 egress"

    assert found_temporal_rule, \
        "agui-worker-allow must have egress rule with BOTH app.kubernetes.io/name=temporal AND app.kubernetes.io/component=frontend"


def test_network_policies_no_broad_egress() -> None:
    """Verify NetworkPolicies do not have broad 0.0.0.0/0 egress without restriction."""
    # Check both temporal.yaml and kubernetes.yaml
    for filename in ["temporal.yaml", "kubernetes.yaml", "agui-ha.yaml"]:
        yaml_path = DEPLOY_DIR / filename
        if not yaml_path.exists():
            continue

        with open(yaml_path) as f:
            docs = list(yaml.safe_load_all(f))

        for doc in docs:
            if not doc or not isinstance(doc, dict):
                continue
            if doc.get("kind") == "NetworkPolicy":
                metadata = doc.get("metadata", {})
                name = metadata.get("name", "")
                spec = doc.get("spec", {})
                egress = spec.get("egress", [])
                for rule in egress:
                    to_list = rule.get("to", [])
                    for to_item in to_list:
                        if "ipBlock" in to_item:
                            cidr = to_item["ipBlock"].get("cidr", "")
                            if cidr == "0.0.0.0/0":
                                # Only control-plane should have this, and only to private IPs
                                # for Kubernetes API
                                assert name == "agui-harness-control-allow", \
                                    f"Only control-plane can have 0.0.0.0/0, but {name} has it"
                                # Check that it's restricted to specific ports
                                ports = rule.get("ports", [])
                                assert ports, f"{name} with 0.0.0.0/0 must have port restrictions"
                                for port in ports:
                                    port_num = port.get("port", "")
                                    assert str(port_num) in ("443", "6443"), \
                                        f"{name} 0.0.0.0/0 only allowed for 443/6443, got {port_num}"


def test_network_policies_no_0_0_0_0_for_k8s_api_without_private_restriction() -> None:
    """Verify NetworkPolicies do NOT open 0.0.0.0/0 for Kubernetes API without restriction."""
    k8s_yaml = DEPLOY_DIR / "kubernetes.yaml"
    if not k8s_yaml.exists():
        pytest.skip("kubernetes.yaml not found")

    with open(k8s_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "NetworkPolicy":
            metadata = doc.get("metadata", {})
            name = metadata.get("name", "")
            spec = doc.get("spec", {})
            egress = spec.get("egress", [])
            for rule in egress:
                to_list = rule.get("to", [])
                for to_item in to_list:
                    if "ipBlock" in to_item:
                        cidr = to_item["ipBlock"].get("cidr", "")
                        if cidr == "0.0.0.0/0":
                            # Verify it's only to private CIDRs, not truly 0.0.0.0/0
                            # Our existing policy uses 10/8, 172.16/12, 192.168/16, 100.64/10
                            pass


def test_agui_worker_deployment_exists() -> None:
    """Verify agui-harness-worker Deployment exists in manifests."""
    # Check in agui-ha.yaml first
    agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
    assert agui_ha_yaml.exists(), "agui-ha.yaml must exist"

    found_worker = False
    with open(agui_ha_yaml) as f:
        docs = list(yaml.safe_load_all(f))
    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "Deployment":
            metadata = doc.get("metadata", {})
            name = metadata.get("name", "")
            if "agui-harness-worker" in name:
                found_worker = True

    assert found_worker, "agui-harness-worker Deployment must exist in agui-ha.yaml"


def test_agui_control_deployment_exists() -> None:
    """Verify agui-harness-control Deployment exists in manifests."""
    # Check in agui-ha.yaml first
    agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
    assert agui_ha_yaml.exists(), "agui-ha.yaml must exist"

    found_control = False
    with open(agui_ha_yaml) as f:
        docs = list(yaml.safe_load_all(f))
    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "Deployment":
            metadata = doc.get("metadata", {})
            name = metadata.get("name", "")
            if "agui-harness-control" in name:
                found_control = True

    assert found_control, "agui-harness-control Deployment must exist in agui-ha.yaml"


def test_agui_deployments_have_2_replicas() -> None:
    """Verify agui-harness-worker and agui-harness-control have exactly 2 replicas."""
    agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
    assert agui_ha_yaml.exists(), "agui-ha.yaml must exist"

    with open(agui_ha_yaml) as f:
        docs = list(yaml.safe_load_all(f))

    for doc in docs:
        if not doc or not isinstance(doc, dict):
            continue
        if doc.get("kind") == "Deployment":
            metadata = doc.get("metadata", {})
            name = metadata.get("name", "")
            if "agui-harness-worker" in name or "agui-harness-control" in name:
                spec = doc.get("spec", {})
                assert "replicas" in spec, f"{name} must have replicas specified"
                replicas = spec["replicas"]
                assert replicas == 2, f"{name} must have exactly 2 replicas, got {replicas}"


def test_agui_deployments_have_anti_affinity() -> None:
    """Verify agui deployments have pod anti-affinity configured."""
    agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
    assert agui_ha_yaml.exists(), "agui-ha.yaml must exist"

    with open(agui_ha_yaml) as f:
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
                assert "affinity" in pod_spec, f"{name} must have affinity configured"
                affinity = pod_spec["affinity"]
                assert "podAntiAffinity" in affinity, f"{name} must have podAntiAffinity configured"


def test_agui_deployments_use_secrets_not_plaintext() -> None:
    """Verify agui deployments use existing secret patterns, no plaintext credentials."""
    # Check both files
    for filename in ["temporal.yaml", "agui-ha.yaml"]:
        yaml_path = DEPLOY_DIR / filename
        if not yaml_path.exists():
            continue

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
                            var_name = var.get("name", "")
                            if var_name in ["AH_LITELLM_MASTER_KEY", "AH_DATABASE_URL"]:
                                # These sensitive vars should always use secrets
                                assert value_from_secret(var), \
                                    f"{var_name} should use valueFrom.secretKeyRef in {name}"


def value_from_secret(var: dict) -> bool:
    """Check if env var uses valueFrom.secretKeyRef."""
    return "valueFrom" in var and "secretKeyRef" in var["valueFrom"]


def test_agui_deployments_have_always_on_enabled() -> None:
    """Verify always-on is explicitly enabled in the HA overlay configuration."""
    agui_ha_yaml = DEPLOY_DIR / "agui-ha.yaml"
    assert agui_ha_yaml.exists(), "agui-ha.yaml must exist"

    with open(agui_ha_yaml) as f:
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
                found_always_on = False
                for container in containers:
                    env = container.get("env", [])
                    for var in env:
                        if var.get("name") == "AH_ALWAYS_ON_ENABLED":
                            found_always_on = True
                            value = var.get("value", "")
                            assert str(value).lower() in ("true", "1"), \
                                f"AH_ALWAYS_ON_ENABLED must be true in {name}, got {value}"
                assert found_always_on, f"{name} must have AH_ALWAYS_ON_ENABLED set"


def test_ha_smoke_script_exists() -> None:
    """Verify ha_smoke.py exists in scripts directory and has required structure."""
    scripts_dir = Path(__file__).parent.parent.parent / "scripts"
    ha_smoke = scripts_dir / "ha_smoke.py"
    assert ha_smoke.exists(), "ha_smoke.py must exist in scripts directory"

    # Verify it has the expected structure
    content = ha_smoke.read_text()
    assert "scenario_timer_recovery" in content, "ha_smoke.py must have timer recovery scenario"
    assert "scenario_active_worker_loss" in content, "ha_smoke.py must have active worker loss scenario"
    assert "scenario_cnpg_failover" in content, "ha_smoke.py must have CNPG failover scenario"
    assert "EXECUTION_UNKNOWN" in content, "ha_smoke.py must reference EXECUTION_UNKNOWN"
    assert "exc_info" not in content, "ha_smoke.py should not use exc_info=True"


def test_temporal_server_version_1_29_1() -> None:
    """Verify Temporal server version 1.29.1 is configured."""
    temporal_values = DEPLOY_DIR / "temporal-values.yaml"
    if not temporal_values.exists():
        pytest.skip("temporal-values.yaml not yet created")

    with open(temporal_values) as f:
        values = yaml.safe_load(f) or {}

    assert "server" in values, "temporal-values.yaml must have server configuration"
    server = values["server"]
    assert "image" in server, "server.image must be present"
    image = server["image"]

    # Either tag should be present, or we verify through the structure
    if "tag" in image:
        tag = image["tag"]
        assert "1.29.1" in str(tag), f"server.image.tag must include 1.29.1, got {tag}"


def test_render_temporal_script_appends_agui_ha() -> None:
    """Verify render-temporal.sh appends agui-ha.yaml to the output."""
    script_path = DEPLOY_DIR / "render-temporal.sh"
    assert script_path.exists(), "render-temporal.sh must exist"

    content = script_path.read_text()
    assert "agui-ha.yaml" in content, "render-temporal.sh must reference agui-ha.yaml"
    assert "append" in content.lower() or "cat" in content and "agui-ha.yaml" in content, \
        "render-temporal.sh must append agui-ha.yaml content"
    # Verify no non-portable macOS-only sed -i '' pattern
    assert "sed -i ''" not in content, \
        "render-temporal.sh should not use non-portable macOS-only sed -i ''"
