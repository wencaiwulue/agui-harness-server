# GHCR Image Publishing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build and publish multi-architecture control-plane and Runner images to GHCR for version tags, backfill `v0.0.1`, and make the Helm Chart consume those images by default.

**Architecture:** A dedicated tag-triggered GitHub Actions workflow prepares both sets of offline assets, builds both Dockerfiles with Buildx, pushes OCI images with provenance/SBOM, and performs authenticated post-push smoke checks. Helm defaults switch to GHCR while Helm E2E explicitly retains local images. Actual anonymous-pull verification occurs only after the workflow is merged, the existing release is dispatched, and both packages are made public.

**Tech Stack:** GitHub Actions, Docker Buildx/QEMU, GHCR, OCI metadata, Python 3.11, pytest, PyYAML, Helm.

## Global Constraints

- Publish exactly `ghcr.io/wencaiwulue/harness-server-control` and `ghcr.io/wencaiwulue/harness-server-runner` for `linux/amd64` and `linux/arm64`.
- Automatic publishing runs only for tags matching `v*.*.*`; branch pushes and pull requests never publish.
- Manual dispatch accepts an existing version tag and checks out that exact commit; never move `v0.0.1`.
- Stable `v0.0.1` produces `0.0.1`, `v0.0.1`, and `latest`; prereleases do not move `latest`.
- Top-level permissions are `contents: read`; only the publish job adds `packages: write`; use `GITHUB_TOKEN`, not a long-lived PAT.
- Keep real upstream keys, LiteLLM master keys, bearer tokens, and user data out of images, labels, and logs.
- Chart application image tags remain `0.0.1`; Helm E2E overrides registry/repository/tag to local test images.
- Do not change third-party dependency mirror behavior or raw local Kubernetes manifests.
- Do not claim GHCR publication or anonymous pulls until those operations have actually succeeded.
- Do not automatically merge the pull request or move/delete existing release tags.

---

### Task 1: Fix arm64 Codex asset selection

**Files:**
- Modify: `scripts/prepare-build-assets.py`
- Test: `tests/unit/test_build_architecture.py`

**Interfaces:**
- Consumes: Existing `CODEX_URL`, `DEPLOY_DIR`, and `download_file(url, dest)` helpers.
- Produces: `get_codex_asset(arch: str) -> tuple[str, Path]`, returning the official download URL and local tarball path for `arm64` or `amd64`.

- [ ] **Step 1: Write the failing regression test**

Append this test to `tests/unit/test_build_architecture.py`:

```python
def test_codex_download_uses_official_architecture_names():
    expected = {"arm64": "aarch64", "amd64": "x86_64"}
    for arch, asset_arch in expected.items():
        url, path = module.get_codex_asset(arch)
        filename = f"codex-{asset_arch}-unknown-linux-musl.tar.gz"
        assert url.endswith(f"/{filename}")
        assert path == module.DEPLOY_DIR / filename
```

- [ ] **Step 2: Run the test and confirm the red baseline**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_build_architecture.py::test_codex_download_uses_official_architecture_names -q
```

Expected: FAIL with `AttributeError` because `get_codex_asset` does not exist.

- [ ] **Step 3: Implement one architecture mapping and use it in main**

Add this function after `get_pypi_wheel_urls` in `scripts/prepare-build-assets.py`:

```python
def get_codex_asset(arch: str) -> tuple[str, Path]:
    """Return the official Codex tarball URL and local path for a Docker architecture."""
    asset_arch = {"arm64": "aarch64", "amd64": "x86_64"}[arch]
    filename = f"codex-{asset_arch}-unknown-linux-musl.tar.gz"
    return CODEX_URL.format(arch=asset_arch), DEPLOY_DIR / filename
```

Replace the Codex download block in `main()` with:

```python
    print("\n📦 Downloading Codex...")
    codex_url, codex_path = get_codex_asset(args.arch)
    download_file(codex_url, codex_path)
```

Delete the old `download_arch = "x86_64" if args.arch == "amd64" else args.arch` assignment. Do not change wheel selection or Dockerfile architecture logic.

- [ ] **Step 4: Run architecture tests and static checks**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_build_architecture.py -q
.venv/bin/python -m ruff check scripts/prepare-build-assets.py tests/unit/test_build_architecture.py
```

Expected: all tests pass and Ruff reports no findings.

- [ ] **Step 5: Commit**

```bash
git add scripts/prepare-build-assets.py tests/unit/test_build_architecture.py
git commit -m "fix: use official arm64 Codex asset name" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

### Task 2: Add the GHCR release workflow

**Files:**
- Create: `.github/workflows/docker-publish.yml`
- Test: `tests/unit/test_ghcr_publish.py`

**Interfaces:**
- Consumes: `get_codex_asset` through `scripts/prepare-build-assets.py --arch arm64|amd64`, both existing Dockerfiles, and release tags.
- Produces: A manually dispatchable `docker-publish.yml` workflow and two GHCR image repositories with OCI metadata, SBOM, and provenance.

- [ ] **Step 1: Write failing workflow contract tests**

Create `tests/unit/test_ghcr_publish.py` with:

```python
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
        ("runner", "deploy/runner.Dockerfile", "ghcr.io/wencaiwulue/harness-server-runner"),
    }
    assets = get_step(workflow, "Prepare offline build assets")["run"]
    assert "python scripts/prepare-build-assets.py --arch arm64" in assets
    assert "python scripts/prepare-build-assets.py --arch amd64" in assets
    login = get_step(workflow, "Log in to GHCR")
    assert login["with"]["password"] == "${{ secrets.GITHUB_TOKEN }}"
    assert "GHCR_PAT" not in WORKFLOW.read_text()
    build = get_step(workflow, "Build and push image")
    assert build["with"]["platforms"] == "linux/amd64,linux/arm64"
    assert build["with"]["push"] == "true"
    assert build["with"]["provenance"] == "mode=max"
    assert build["with"]["sbom"] == "true"
    assert build["with"]["cache-to"] == "type=gha,mode=max,scope=${{ matrix.component }}"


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
    assert "import agui_harness.runner.app" in smoke
    assert '--entrypoint codex "$image" --version' in smoke
```

- [ ] **Step 2: Run tests and confirm the missing-workflow failure**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_ghcr_publish.py -q
```

Expected: all three tests FAIL with `FileNotFoundError` for `.github/workflows/docker-publish.yml`.

- [ ] **Step 3: Create the complete workflow**

Create `.github/workflows/docker-publish.yml` with:

```yaml
name: Publish container images

on:
  push:
    tags:
      - "v*.*.*"
  workflow_dispatch:
    inputs:
      tag:
        description: Existing version tag to publish (for example v0.0.1)
        required: true
        type: string

permissions:
  contents: read

concurrency:
  group: ghcr-${{ github.repository }}-${{ inputs.tag || github.ref_name }}
  cancel-in-progress: false

jobs:
  publish:
    name: Build and publish ${{ matrix.component }}
    runs-on: ubuntu-latest
    timeout-minutes: 45
    permissions:
      contents: read
      packages: write
    strategy:
      fail-fast: false
      matrix:
        include:
          - component: control
            dockerfile: deploy/control-plane.Dockerfile
            image: ghcr.io/wencaiwulue/harness-server-control
          - component: runner
            dockerfile: deploy/runner.Dockerfile
            image: ghcr.io/wencaiwulue/harness-server-runner
    env:
      RELEASE_TAG: ${{ inputs.tag || github.ref_name }}
    steps:
      - name: Check out release
        uses: actions/checkout@v4
        with:
          ref: ${{ inputs.tag || github.ref }}
          fetch-depth: 0

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Validate release tag
        id: release
        run: |
          python - <<'PY'
          import os
          import re
          import subprocess

          tag = os.environ["RELEASE_TAG"]
          pattern = (
              r"v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
              r"(?:-(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)"
              r"(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*)?"
              r"(?:\+[0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*)?"
          )
          if re.fullmatch(pattern, tag) is None:
              raise SystemExit(f"Invalid semantic version tag: {tag}")
          tags = subprocess.check_output(
              ["git", "tag", "--points-at", "HEAD"], text=True
          ).splitlines()
          if tag not in tags:
              raise SystemExit(f"Tag {tag} does not point at checked-out HEAD")
          print(f"Validated {tag} at {subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()}")
          PY
          echo "revision=$(git rev-parse HEAD)" >> "$GITHUB_OUTPUT"

      - name: Prepare offline build assets
        run: |
          python -m pip install --upgrade pip
          python -m pip install httpx==0.28.1
          python scripts/prepare-build-assets.py --arch arm64
          python scripts/prepare-build-assets.py --arch amd64

      - name: Set up QEMU
        uses: docker/setup-qemu-action@v3

      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3

      - name: Log in to GHCR
        uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}

      - name: Generate image metadata
        id: meta
        uses: docker/metadata-action@v5
        with:
          images: ${{ matrix.image }}
          flavor: |
            latest=auto
          tags: |
            type=semver,pattern={{version}},value=${{ env.RELEASE_TAG }}
            type=raw,value=${{ env.RELEASE_TAG }}
          labels: |
            org.opencontainers.image.source=https://github.com/${{ github.repository }}
            org.opencontainers.image.revision=${{ steps.release.outputs.revision }}
            org.opencontainers.image.licenses=NOASSERTION

      - name: Build and push image
        uses: docker/build-push-action@v6
        with:
          context: .
          file: ${{ matrix.dockerfile }}
          platforms: linux/amd64,linux/arm64
          push: true
          tags: ${{ steps.meta.outputs.tags }}
          labels: ${{ steps.meta.outputs.labels }}
          cache-from: type=gha,scope=${{ matrix.component }}
          cache-to: type=gha,mode=max,scope=${{ matrix.component }}
          provenance: mode=max
          sbom: true

      - name: Verify published image
        run: |
          image="${{ matrix.image }}:${RELEASE_TAG}"
          docker buildx imagetools inspect "$image" > /tmp/image-manifest.txt
          grep -q 'linux/amd64' /tmp/image-manifest.txt
          grep -q 'linux/arm64' /tmp/image-manifest.txt
          docker pull --platform linux/amd64 "$image"
          if [[ "${{ matrix.component }}" == "control" ]]; then
            docker run --rm --platform linux/amd64 --entrypoint python "$image" \
              -c 'import agui_harness.api.app; import agui_harness.runner.app'
          else
            docker run --rm --platform linux/amd64 --entrypoint python "$image" \
              -c 'import agui_harness.runner.app'
            docker run --rm --platform linux/amd64 --entrypoint codex "$image" --version
          fi
```

`NOASSERTION` is intentional: the repository currently has no license file, so the workflow must not invent an MIT/Apache license label. The revision output comes from the checked-out tag rather than `github.sha`, which can refer to the default branch during manual dispatch.

- [ ] **Step 4: Run workflow and architecture tests**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_ghcr_publish.py tests/unit/test_build_architecture.py -q
.venv/bin/python -m ruff check tests/unit/test_ghcr_publish.py tests/unit/test_build_architecture.py
```

Expected: all tests pass and Ruff reports no findings.

- [ ] **Step 5: Commit**

```bash
git add .github/workflows/docker-publish.yml tests/unit/test_ghcr_publish.py
git commit -m "ci: publish multi-architecture images to GHCR" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

### Task 3: Switch Helm defaults to GHCR without breaking local E2E

**Files:**
- Modify: `charts/agui-harness-server/values.yaml`
- Modify: `scripts/helm_e2e.sh`
- Test: `tests/integration/test_helm_chart.py`
- Test: `tests/unit/test_release_version.py`
- Test: `tests/unit/test_build_architecture.py`

**Interfaces:**
- Consumes: The two image names and `0.0.1` release tags produced by Task 2.
- Produces: GHCR-backed default/HA/China Chart renders and explicit local image settings for `scripts/helm_e2e.sh`.

- [ ] **Step 1: Add failing Chart and release-metadata tests**

Add this test to `tests/integration/test_helm_chart.py`:

```python
def test_default_profile_uses_published_ghcr_images(default_chart):
    _, documents = default_chart
    control = next(
        doc for doc in by_kind(documents, "Deployment")
        if doc["metadata"]["labels"].get("app") == "agui-harness-control"
    )
    container = control["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == "ghcr.io/wencaiwulue/harness-server-control:0.0.1"
    assert env_value(container, "AH_RUNNER_IMAGE")["value"] == (
        "ghcr.io/wencaiwulue/harness-server-runner:0.0.1"
    )
```

In `test_china_profile_changes_public_dependencies_only`, replace the two local-image assertions with:

```python
    assert 'image: "ghcr.io/wencaiwulue/harness-server-control:0.0.1"' in raw
    assert 'image: "ghcr.io/wencaiwulue/harness-server-runner:0.0.1"' in raw
```

In `test_private_registry_and_pull_secrets_are_configurable`, update expected images to:

```python
    assert pod["containers"][0]["image"] == (
        "registry.cn-hangzhou.aliyuncs.com/example/wencaiwulue/harness-server-control:0.0.1"
    )
    assert runner_env["value"] == (
        "registry.cn-hangzhou.aliyuncs.com/example/wencaiwulue/harness-server-runner:0.0.1"
    )
```

In `tests/unit/test_release_version.py`, after reading `chart`, add:

```python
    values = yaml.safe_load((ROOT / "charts" / "agui-harness-server" / "values.yaml").read_text())
```

Before the final metadata assertion, add:

```python
    assert values["images"]["control"]["tag"] == project_version
    assert values["images"]["runner"]["tag"] == project_version
```

Append this test to `tests/unit/test_build_architecture.py`:

```python
def test_helm_e2e_explicitly_uses_local_application_images():
    content = (ROOT / "scripts" / "helm_e2e.sh").read_text()
    for component in ("control", "runner"):
        assert f"--set images.{component}.registry=" in content
        assert f"--set images.{component}.repository=agui-harness-{component}" in content
        assert f"--set images.{component}.tag=local" in content
```

- [ ] **Step 2: Run tests and confirm the old defaults fail**

Run:

```bash
helm dependency build charts/agui-harness-server
.venv/bin/python -m pytest \
  tests/integration/test_helm_chart.py::test_default_profile_uses_published_ghcr_images \
  tests/unit/test_release_version.py \
  tests/unit/test_build_architecture.py::test_helm_e2e_explicitly_uses_local_application_images -q
```

Expected: FAIL on local Chart images/tags and missing Helm E2E overrides.

- [ ] **Step 3: Update application image defaults**

Replace only `images.control` and `images.runner` in `charts/agui-harness-server/values.yaml` with:

```yaml
  control:
    registry: ghcr.io
    repository: wencaiwulue/harness-server-control
    tag: 0.0.1
    pullPolicy: IfNotPresent
  runner:
    registry: ghcr.io
    repository: wencaiwulue/harness-server-runner
    tag: 0.0.1
    pullPolicy: IfNotPresent
```

Leave every third-party image value unchanged.

- [ ] **Step 4: Pin Helm E2E to local images**

Replace the `HELM_ARGS` block in `scripts/helm_e2e.sh` with:

```bash
HELM_ARGS=(
  --set fullnameOverride=agui-harness
  --set 'workspaces.users={e2e,live-test}'
  --set litellm.baseUrl=http://litellm:4000
  --set images.control.registry=
  --set images.control.repository=agui-harness-control
  --set images.control.tag=local
  --set images.runner.registry=
  --set images.runner.repository=agui-harness-runner
  --set images.runner.tag=local
)
```

Do not change `scripts/kind_e2e.sh`, `deploy/kubernetes.yaml`, or `values-china.yaml`.

- [ ] **Step 5: Run Chart, metadata, and architecture verification**

Run:

```bash
.venv/bin/python -m pytest \
  tests/integration/test_helm_chart.py \
  tests/unit/test_release_version.py \
  tests/unit/test_build_architecture.py -q
helm lint charts/agui-harness-server
helm lint charts/agui-harness-server -f charts/agui-harness-server/values-ha.yaml
helm template agui charts/agui-harness-server >/dev/null
.venv/bin/python -m ruff check tests/integration/test_helm_chart.py tests/unit/test_release_version.py tests/unit/test_build_architecture.py
```

Expected: all tests/lints/templates pass and default output contains GHCR application images.

- [ ] **Step 6: Commit**

```bash
git add charts/agui-harness-server/values.yaml scripts/helm_e2e.sh \
  tests/integration/test_helm_chart.py tests/unit/test_release_version.py \
  tests/unit/test_build_architecture.py
git commit -m "feat: use published GHCR images in Helm" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

### Task 4: Document published images and verify the complete change

**Files:**
- Modify: `README.md`
- Modify: `README.zh-CN.md`
- Modify: `charts/agui-harness-server/README.md`
- Test: `tests/unit/test_readme_languages.py`
- Test: `tests/integration/test_helm_chart.py`

**Interfaces:**
- Consumes: Workflow and image names from Task 2 and Helm defaults from Task 3.
- Produces: Matching English/Chinese installation guidance and an explicit post-merge publication/visibility runbook.

- [ ] **Step 1: Add failing documentation tests**

Append this test to `tests/unit/test_readme_languages.py`:

```python
def test_readmes_document_ghcr_images_architectures_and_backfill():
    for readme in (ENGLISH, CHINESE):
        text = readme.read_text()
        assert "ghcr.io/wencaiwulue/harness-server-control" in text
        assert "ghcr.io/wencaiwulue/harness-server-runner" in text
        assert "linux/amd64" in text
        assert "linux/arm64" in text
        assert "gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1" in text
```

Append this test to `tests/integration/test_helm_chart.py`:

```python
def test_chart_readme_documents_ghcr_and_public_package_setup():
    text = (CHART / "README.md").read_text()
    assert "ghcr.io/wencaiwulue/harness-server-control" in text
    assert "ghcr.io/wencaiwulue/harness-server-runner" in text
    assert "gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1" in text
    assert "Package settings" in text
    assert "private by default" in text
```

- [ ] **Step 2: Run documentation tests and confirm failure**

Run:

```bash
.venv/bin/python -m pytest \
  tests/unit/test_readme_languages.py::test_readmes_document_ghcr_images_architectures_and_backfill \
  tests/integration/test_helm_chart.py::test_chart_readme_documents_ghcr_and_public_package_setup -q
```

Expected: FAIL because the GHCR names and backfill command are not documented.

- [ ] **Step 3: Add matching English and Chinese sections**

Insert this `###` section immediately before the existing Helm dependency command block in `README.md`:

````markdown
### Published GHCR images

| Component | Image |
|---|---|
| Control plane and Temporal Worker | `ghcr.io/wencaiwulue/harness-server-control` |
| Ephemeral Harness Runner | `ghcr.io/wencaiwulue/harness-server-runner` |

Both images support `linux/amd64` and `linux/arm64`. Stable version tags publish both `0.0.1`-style and `v0.0.1`-style tags and move `latest`; prereleases do not move `latest`. Pin an immutable version for production rather than relying on `latest`.

After the workflow reaches the default branch, maintainers can backfill the existing release without moving its tag:

```bash
gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1
```

New GHCR packages are private by default. After the first successful publish, maintainers must open each package's **Package settings** and set visibility to **Public**, as approved for this project. GitHub states that a public package cannot be switched back to private. Anonymous pulls are supported only after this one-time visibility change.
````

Insert the corresponding section at the same location in `README.zh-CN.md`, using exactly the same command block:

````markdown
### 已发布的 GHCR 镜像

| 组件 | 镜像 |
|---|---|
| 控制面与 Temporal Worker | `ghcr.io/wencaiwulue/harness-server-control` |
| 临时 Harness Runner | `ghcr.io/wencaiwulue/harness-server-runner` |

两个镜像均支持 `linux/amd64` 和 `linux/arm64`。稳定版本同时发布 `0.0.1` 和 `v0.0.1` 形式的标签并更新 `latest`；预发布版本不会更新 `latest`。生产环境应固定不可变版本，不要依赖 `latest`。

工作流进入默认分支后，维护者可以补发已有版本，无需移动其 tag：

```bash
gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1
```

新 GHCR Package 默认为私有。首次成功发布后，维护者必须打开每个 Package 的 **Package settings**，按本项目已确认的策略将可见性设置为 **Public**。GitHub 说明公开 Package 不能再改回私有。只有完成这一次性可见性设置后，才支持匿名拉取。
````

- [ ] **Step 4: Update Chart documentation**

In `charts/agui-harness-server/README.md`, replace the local-image prerequisite bullet with:

````markdown
- Application images default to public GHCR repositories for `linux/amd64` and `linux/arm64`; every image remains independently overridable for private registries and local testing.
```

Add this section before `## Required Secrets`:

````markdown
## Published application images

- Control plane and Temporal Worker: `ghcr.io/wencaiwulue/harness-server-control`
- Runner: `ghcr.io/wencaiwulue/harness-server-runner`

Stable releases publish both version forms and `latest`; prereleases do not move `latest`. The Chart pins `0.0.1` rather than `latest`. Helm E2E overrides these defaults to local kind images.

After the publishing workflow is merged, a maintainer can backfill the first release:

```bash
gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1
```

GHCR packages are private by default, even when connected to a public repository. Open each package's **Package settings** and change visibility to **Public** after the first publish. This project explicitly chooses public images; GitHub does not allow changing them back to private. Verify unauthenticated pulls before claiming public availability.
````

Update the first two rows of `## Important values` to:

````markdown
| `images.control.*` | `ghcr.io/wencaiwulue/harness-server-control:0.0.1` | API image and registry |
| `images.runner.*` | `ghcr.io/wencaiwulue/harness-server-runner:0.0.1` | Worker and ephemeral Runner image |
```

- [ ] **Step 5: Run documentation and bilingual consistency tests**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_readme_languages.py tests/integration/test_helm_chart.py -q
.venv/bin/python -m ruff check tests/unit/test_readme_languages.py tests/integration/test_helm_chart.py
```

Expected: all tests pass, including equal bilingual heading/command structure and valid relative links.

- [ ] **Step 6: Run fresh full verification**

Run:

```bash
.venv/bin/python -m pytest -q -k 'not e2e'
.venv/bin/python -m ruff check src tests scripts
.venv/bin/python -m mypy src
helm lint charts/agui-harness-server
helm lint charts/agui-harness-server -f charts/agui-harness-server/values-ha.yaml
helm lint charts/agui-harness-server -f charts/agui-harness-server/values-ha.yaml -f charts/agui-harness-server/values-china.yaml
helm template agui charts/agui-harness-server >/dev/null
helm template agui charts/agui-harness-server -f charts/agui-harness-server/values-ha.yaml >/dev/null
helm package charts/agui-harness-server --destination /tmp
git diff --check
git diff --check origin/master...HEAD
```

Expected: zero test failures, zero Ruff/mypy errors, successful Helm operations, and no whitespace errors. Push the branch and require the existing GitHub Linux Kubernetes integration/E2E workflow to pass before offering completion options.

- [ ] **Step 7: Commit**

```bash
git add README.md README.zh-CN.md charts/agui-harness-server/README.md \
  tests/unit/test_readme_languages.py tests/integration/test_helm_chart.py
git commit -m "docs: document GHCR image installation and publishing" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

## Post-merge publication and anonymous-pull verification

These steps are deliberately separate from implementation and require the pull request to be merged by an authorized user. Do not rewrite `v0.0.1`.

1. Dispatch and watch the backfill from the default branch:

```bash
gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1
sleep 5
run_id=$(gh run list --repo wencaiwulue/harness-server --workflow docker-publish.yml --event workflow_dispatch --limit 1 --json databaseId --jq '.[0].databaseId')
gh run watch "$run_id" --repo wencaiwulue/harness-server --exit-status
```

2. Open the two package pages and use **Package settings → Danger Zone → Change visibility → Public** for each:

- `https://github.com/users/wencaiwulue/packages/container/package/harness-server-control`
- `https://github.com/users/wencaiwulue/packages/container/package/harness-server-runner`

3. Verify both images using an empty Docker configuration so cached GHCR credentials cannot make an anonymous pull appear successful:

```bash
export DOCKER_CONFIG="$(mktemp -d)"
docker buildx imagetools inspect ghcr.io/wencaiwulue/harness-server-control:0.0.1
docker buildx imagetools inspect ghcr.io/wencaiwulue/harness-server-runner:0.0.1
docker pull --platform linux/amd64 ghcr.io/wencaiwulue/harness-server-control:0.0.1
docker pull --platform linux/amd64 ghcr.io/wencaiwulue/harness-server-runner:0.0.1
docker run --rm --platform linux/amd64 --entrypoint python \
  ghcr.io/wencaiwulue/harness-server-control:0.0.1 \
  -c 'import agui_harness.api.app; import agui_harness.runner.app'
docker run --rm --platform linux/amd64 --entrypoint codex \
  ghcr.io/wencaiwulue/harness-server-runner:0.0.1 --version
```

4. Record the workflow run URL, package URLs, architecture manifests, Codex version output, and anonymous-pull results. If any step fails, report that exact status rather than treating unit tests as release evidence.
