import os
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "docker-publish.yml"


def load_workflow():
    return yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)


def get_step(workflow, name):
    return next(step for step in workflow["jobs"]["publish"]["steps"] if step.get("name") == name)


def test_release_triggers_and_exact_tag_checkout():
    workflow = load_workflow()
    triggers = workflow["on"]
    assert triggers["push"] == {"tags": ["v*.*.*"]}
    assert "pull_request" not in triggers
    assert triggers["workflow_dispatch"]["inputs"]["tag"] == {
        "description": "Existing version tag to publish (for example v0.0.1)",
        "required": "true",
        "type": "string",
    }
    checkout = get_step(workflow, "Check out release")
    assert checkout["with"]["ref"] == "${{ inputs.tag || github.ref }}"
    assert checkout["with"]["fetch-depth"] == "0"
    validation = get_step(workflow, "Validate release tag")["run"]
    assert "re.fullmatch" in validation
    assert '["git", "tag", "--points-at", "HEAD"]' in validation
    assert '"revision=$(git rev-parse HEAD)"' in validation


def test_matrix_permissions_assets_and_multiarch_build():
    workflow = load_workflow()
    assert workflow["permissions"] == {"contents": "read"}
    job = workflow["jobs"]["publish"]
    assert job["permissions"] == {"contents": "read", "packages": "write"}
    assert job["strategy"]["fail-fast"] == "false"
    assert {
        (item["component"], item["dockerfile"], item["image"])
        for item in job["strategy"]["matrix"]["include"]
    } == {
        ("control", "deploy/control-plane.Dockerfile", "ghcr.io/wencaiwulue/harness-server-control"),
        ("harness", "deploy/harness.Dockerfile", "ghcr.io/wencaiwulue/harness-server-harness"),
        ("sandbox", "deploy/sandbox.Dockerfile", "ghcr.io/wencaiwulue/harness-server-sandbox"),
    }
    assets = get_step(workflow, "Prepare offline build assets")["run"]
    tool = '"$GITHUB_WORKSPACE/publishing-tools/scripts/prepare-build-assets.py"'
    assert f"python {tool} --arch arm64" in assets
    assert f"python {tool} --arch amd64" in assets
    login = get_step(workflow, "Log in to GHCR")
    assert login["with"]["password"] == "${{ secrets.GITHUB_TOKEN }}"
    assert "GHCR_PAT" not in WORKFLOW.read_text()
    build = get_step(workflow, "Build and push image")
    assert build["with"]["platforms"] == "linux/amd64,linux/arm64"
    assert build["with"]["push"] == "true"
    assert build["with"]["provenance"] == "mode=max"
    assert build["with"]["sbom"] == "true"
    assert build["with"]["cache-to"] == "type=gha,mode=max,scope=${{ matrix.component }}"


def test_asset_preparation_installs_requests_dependency():
    workflow = load_workflow()
    assets = get_step(workflow, "Prepare offline build assets")["run"]
    script = (ROOT / "scripts" / "prepare-build-assets.py").read_text()
    assert "import requests" in script
    assert "python -m pip install requests==2.34.2" in assets


def test_release_tags_oci_revision_and_post_push_smoke():
    workflow = load_workflow()
    metadata = get_step(workflow, "Generate image metadata")["with"]
    assert metadata["flavor"].strip() == "latest=auto"
    assert "type=semver,pattern={{version}},value=${{ env.RELEASE_TAG }}" in metadata["tags"]
    assert "type=raw,value=${{ env.RELEASE_TAG }}" in metadata["tags"]
    assert "org.opencontainers.image.revision=${{ steps.release.outputs.revision }}" in metadata["labels"]
    assert "org.opencontainers.image.licenses=NOASSERTION" in metadata["labels"]
    smoke = get_step(workflow, "Verify published image")["run"]
    assert "docker buildx imagetools inspect" in smoke
    assert "grep -q 'linux/amd64'" in smoke
    assert "grep -q 'linux/arm64'" in smoke
    assert "import agui_harness.api.app" in smoke
    assert "import agui_harness.temporal.worker" in smoke
    assert "import agui_harness.sandbox.app" in smoke
    assert '--entrypoint codex' not in smoke


def test_backfill_uses_publishing_tools_from_workflow_commit():
    workflow = load_workflow()
    tools = get_step(workflow, "Check out publishing tools")
    assert tools["with"]["ref"] == "${{ github.sha }}"
    assert tools["with"]["path"] == "publishing-tools"
    assert tools["with"]["sparse-checkout"].strip() == "scripts/prepare-build-assets.py"
    assert tools["with"]["sparse-checkout-cone-mode"] == "false"
    release = get_step(workflow, "Check out release")
    assert release["with"]["path"] == "release"
    validation = get_step(workflow, "Validate release tag")
    assert validation["working-directory"] == "release"
    assets = get_step(workflow, "Prepare offline build assets")
    assert assets["working-directory"] == "release"
    tool = '"$GITHUB_WORKSPACE/publishing-tools/scripts/prepare-build-assets.py"'
    assert f"python {tool} --arch arm64" in assets["run"]
    assert f"python {tool} --arch amd64" in assets["run"]
    build = get_step(workflow, "Build and push image")["with"]
    assert build["context"] == "release"
    assert build["file"] == "release/${{ matrix.dockerfile }}"


def test_release_validation_rejects_docker_incompatible_build_metadata(tmp_path):
    workflow = load_workflow()
    validation = get_step(workflow, "Validate release tag")["run"]
    python_code = validation.split("python - <<'PY'\n", 1)[1].split("\nPY", 1)[0]
    result = subprocess.run(
        [sys.executable, "-"],
        input=python_code,
        text=True,
        capture_output=True,
        cwd=tmp_path,
        env={**os.environ, "RELEASE_TAG": "v0.0.1+build.1"},
        check=False,
    )
    assert result.returncode != 0
    assert "Invalid semantic version tag" in result.stderr
