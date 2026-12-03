import json
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "charts" / "agui-harness-server"


def helm_template(*values_files: str, settings: tuple[str, ...] = ()) -> tuple[str, list[dict]]:
    command = ["helm", "template", "agui", str(CHART)]
    for values_file in values_files:
        command.extend(["-f", str(CHART / values_file)])
    for setting in settings:
        command.extend(["--set", setting])
    result = subprocess.run(command, check=False, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return result.stdout, [doc for doc in yaml.safe_load_all(result.stdout) if doc]


@pytest.fixture(scope="module")
def default_chart():
    return helm_template()


@pytest.fixture(scope="module")
def ha_chart():
    return helm_template("values-ha.yaml")


@pytest.fixture(scope="module")
def china_chart():
    return helm_template("values-ha.yaml", "values-china.yaml")


def by_kind(documents, kind):
    return [doc for doc in documents if doc["kind"] == kind]


def env_value(container, name):
    return next(env for env in container["env"] if env["name"] == name)


def test_default_profile_uses_native_postgres_temporal_and_sandbox(default_chart):
    raw, documents = default_chart
    control = next(
        doc for doc in by_kind(documents, "Deployment")
        if doc["metadata"]["labels"].get("app") == "agui-harness-control"
    )
    assert control["spec"]["replicas"] == 1
    container = control["spec"]["template"]["spec"]["containers"][0]
    assert env_value(container, "AH_ALWAYS_ON_ENABLED")["value"] == "true"
    assert env_value(container, "AH_DATABASE_URL")["valueFrom"]["secretKeyRef"]["name"] == "agui-postgres-credentials"
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    worker = next(doc for doc in by_kind(documents, "Deployment") if doc["metadata"]["labels"].get("app") == "agui-harness-worker")
    assert worker["spec"]["replicas"] == 1
    assert by_kind(documents, "Cluster")[0]["spec"]["instances"] == 2
    assert not by_kind(documents, "PersistentVolumeClaim")
    assert by_kind(documents, "RuntimeClass")[0]["handler"] == "runsc"
    assert not any("sqlite" in env.get("value", "") for env in container["env"] if isinstance(env.get("value"), str))
    assert "mock-master" not in raw
    assert "change-me" not in raw


def test_default_profile_configures_claude_and_codex_models(default_chart):
    _, documents = default_chart
    deployments = by_kind(documents, "Deployment")
    for component in ("agui-harness-control", "agui-harness-worker"):
        deployment = next(
            doc for doc in deployments
            if doc["metadata"]["labels"].get("app") == component
        )
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        models = json.loads(env_value(container, "AH_ENGINE_MODELS")["value"])
        assert models == {
            "claude_code": ["claude-default"],
            "codex": ["codex-default"],
        }


def test_default_profile_uses_published_native_ghcr_images(default_chart):
    _, documents = default_chart
    deployments = by_kind(documents, "Deployment")
    control = next(doc for doc in deployments if doc["metadata"]["labels"].get("app") == "agui-harness-control")
    worker = next(doc for doc in deployments if doc["metadata"]["labels"].get("app") == "agui-harness-worker")
    container = control["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == "ghcr.io/wencaiwulue/harness-server-control:0.1.0"
    assert env_value(container, "AH_SANDBOX_IMAGE")["value"] == "ghcr.io/wencaiwulue/harness-server-sandbox:0.1.0"
    assert worker["spec"]["template"]["spec"]["containers"][0]["image"] == "ghcr.io/wencaiwulue/harness-server-harness:0.1.0"


def test_ha_profile_has_synchronous_database_and_two_replicas(ha_chart):
    raw, documents = ha_chart
    deployments = by_kind(documents, "Deployment")
    for component in ("agui-harness-control", "agui-harness-worker"):
        deployment = next(doc for doc in deployments if doc["metadata"]["labels"].get("app") == component)
        assert deployment["spec"]["replicas"] == 2
    cluster = by_kind(documents, "Cluster")[0]
    assert cluster["spec"]["instances"] == 2
    assert cluster["spec"]["postgresql"]["synchronous"] == {
        "method": "any", "number": 1, "dataDurability": "required"
    }
    temporal_deployments = [
        doc for doc in deployments
        if doc["metadata"]["labels"].get("app.kubernetes.io/name") == "temporal"
    ]
    assert temporal_deployments
    assert all(doc["spec"]["replicas"] >= 2 for doc in temporal_deployments)
    assert not by_kind(documents, "Secret")
    assert "mock-master" not in raw
    assert "change-me" not in raw
    jobs = by_kind(documents, "Job")
    namespace_job = next(job for job in jobs if "temporal-namespace" in job["metadata"]["name"])
    pod_labels = namespace_job["spec"]["template"]["metadata"]["labels"]
    assert pod_labels["app.kubernetes.io/name"] == "temporal"
    assert pod_labels["app.kubernetes.io/component"] == "frontend"
    schema_job = next(job for job in jobs if job["metadata"]["name"].endswith("temporal-schema"))
    assert schema_job["metadata"]["annotations"]["helm.sh/hook"] == "post-install,post-upgrade"
    assert schema_job["spec"]["activeDeadlineSeconds"] == 900
    assert not any("pre-install" in doc.get("metadata", {}).get("annotations", {}).get("helm.sh/hook", "") for doc in documents)


def test_temporal_namespace_bootstrap_is_retried_on_install_and_upgrade(ha_chart):
    _, documents = ha_chart
    job = next(
        job for job in by_kind(documents, "Job")
        if job["metadata"]["name"].endswith("temporal-namespace")
    )
    annotations = job["metadata"]["annotations"]
    assert annotations["helm.sh/hook"] == "post-install,post-upgrade"
    assert annotations["helm.sh/hook-weight"] == "30"
    schema_job = next(
        job for job in by_kind(documents, "Job")
        if job["metadata"]["name"].endswith("temporal-schema")
    )
    assert int(annotations["helm.sh/hook-weight"]) > int(schema_job["metadata"]["annotations"]["helm.sh/hook-weight"])
    assert "before-hook-creation" in annotations["helm.sh/hook-delete-policy"]
    assert job["spec"]["backoffLimit"] == 20
    assert job["spec"]["activeDeadlineSeconds"] == 900


def test_default_deny_and_scoped_native_network_policies(ha_chart):
    _, documents = ha_chart
    policies = by_kind(documents, "NetworkPolicy")
    assert any(doc["spec"]["podSelector"] == {} for doc in policies)
    sandbox = next(doc for doc in policies if doc["spec"]["podSelector"].get("matchLabels", {}).get("app") == "agui-harness-sandbox")
    assert sandbox["spec"]["ingress"] == [{
        "from": [{"podSelector": {"matchLabels": {"app": "agui-harness-worker"}}}],
        "ports": [{"port": 8080, "protocol": "TCP"}],
    }]
    assert sandbox["spec"].get("egress", []) == []
    worker = next(doc for doc in policies if doc["spec"]["podSelector"].get("matchLabels", {}).get("app") == "agui-harness-worker")
    assert any(rule.get("ports") == [{"port": 8080, "protocol": "TCP"}] for rule in worker["spec"]["egress"])
    for policy in policies:
        rendered = yaml.safe_dump(policy)
        assert "0.0.0.0/0" not in rendered


def test_china_profile_changes_public_dependencies_only(china_chart):
    raw, _ = china_chart
    assert "docker.m.daocloud.io/temporalio/server:1.29.1" in raw
    assert "docker.m.daocloud.io/temporalio/admin-tools" in raw
    assert "docker.m.daocloud.io/library/postgres:16-alpine" in raw
    assert "ghcr.m.daocloud.io/cloudnative-pg/postgresql:18.7-system-trixie" in raw
    assert 'image: "ghcr.io/wencaiwulue/harness-server-control:0.1.0"' in raw
    assert 'image: "ghcr.io/wencaiwulue/harness-server-harness:0.1.0"' in raw
    assert "ghcr.io/wencaiwulue/harness-server-sandbox:0.1.0" in raw


def test_private_registry_and_pull_secrets_are_configurable():
    _, documents = helm_template(settings=(
        "images.control.registry=registry.cn-hangzhou.aliyuncs.com/example",
        "images.harness.registry=registry.cn-hangzhou.aliyuncs.com/example",
        "images.sandbox.registry=registry.cn-hangzhou.aliyuncs.com/example",
        "imagePullSecrets[0].name=registry-credentials",
    ))
    deployments = by_kind(documents, "Deployment")
    control = next(doc for doc in deployments if doc["metadata"]["labels"].get("app") == "agui-harness-control")
    worker = next(doc for doc in deployments if doc["metadata"]["labels"].get("app") == "agui-harness-worker")
    pod = control["spec"]["template"]["spec"]
    assert pod["imagePullSecrets"] == [{"name": "registry-credentials"}]
    assert pod["containers"][0]["image"] == (
        "registry.cn-hangzhou.aliyuncs.com/example/wencaiwulue/harness-server-control:0.1.0"
    )
    assert env_value(pod["containers"][0], "AH_SANDBOX_IMAGE")["value"] == (
        "registry.cn-hangzhou.aliyuncs.com/example/wencaiwulue/harness-server-sandbox:0.1.0"
    )
    assert worker["spec"]["template"]["spec"]["containers"][0]["image"] == (
        "registry.cn-hangzhou.aliyuncs.com/example/wencaiwulue/harness-server-harness:0.1.0"
    )


def test_explicit_workspace_users_create_only_requested_pvcs():
    _, documents = helm_template(settings=("workspaces.users[0]=alice", "workspaces.users[1]=bob"))
    names = {doc["metadata"]["name"] for doc in by_kind(documents, "PersistentVolumeClaim")}
    assert "ah-user-alice" in names
    assert "ah-user-bob" in names
    assert not any("live-test" in name or name.endswith("-e2e") for name in names)


@pytest.mark.parametrize("settings", [
    ("database.type=sqlite",),
    ("workspaces.users[0]=invalid_user",),
])
def test_invalid_values_fail_schema_validation(settings):
    command = ["helm", "template", "agui", str(CHART)]
    for setting in settings:
        command.extend(["--set", setting])
    result = subprocess.run(command, check=False, capture_output=True, text=True)
    assert result.returncode != 0
    assert "values don't meet the specifications" in result.stderr


def test_chart_readme_documents_ghcr_and_public_package_setup():
    text = (CHART / "README.md").read_text()
    assert "ghcr.io/wencaiwulue/harness-server-control" in text
    assert "ghcr.io/wencaiwulue/harness-server-harness" in text
    assert "ghcr.io/wencaiwulue/harness-server-sandbox" in text
    assert "gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1" in text
    assert "Package settings" in text
    assert "private by default" in text
