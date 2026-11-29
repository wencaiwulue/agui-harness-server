# GHCR Image Publishing Design

## Goal

Publish production-ready control-plane and Runner container images to GHCR from GitHub Actions, and make the Helm Chart use those images by default. Release publishing is triggered only by version tags, with a manual backfill path for the existing `v0.0.1` release.

## Published images

Publish two public, multi-architecture images:

- `ghcr.io/wencaiwulue/harness-server-control`
- `ghcr.io/wencaiwulue/harness-server-runner`

Both images support `linux/amd64` and `linux/arm64`. The existing offline build-asset script is run once for each architecture before Buildx builds either image. No upstream API keys, LiteLLM master keys, webhook bearer tokens, or user data are included in the build context or image labels.

For a stable tag such as `v0.0.1`, each image receives:

- `0.0.1`
- `v0.0.1`
- `latest`

A prerelease SemVer tag receives its version tags but does not move `latest`. Existing release tags are never moved to a different commit.

## GitHub Actions workflow

Add a dedicated `.github/workflows/docker-publish.yml` workflow.

Automatic publishing uses only `push` events for tags matching `v*.*.*`; branch pushes and pull requests do not publish images. The workflow also supports `workflow_dispatch` with a required tag input. Manual execution uses the workflow definition from the default branch, checks out the requested existing tag, and verifies that the checked-out commit has exactly that tag. This supports backfilling `v0.0.1` without recreating or moving it.

The workflow:

1. Checks out the exact release commit and validates the version tag format.
2. Prepares both amd64 and arm64 offline wheel and Codex assets.
3. Sets up QEMU and Docker Buildx.
4. Authenticates to GHCR with the workflow `GITHUB_TOKEN` through `docker/login-action`.
5. Uses `docker/metadata-action` and `docker/build-push-action` once per image, targeting both architectures and using per-image GitHub Actions build caches.
6. Adds OCI source/revision/license metadata, BuildKit provenance, and an SBOM.
7. Verifies both architecture manifests, imports the control-plane application, and runs `codex --version` in the Runner image.

Top-level workflow permissions remain `contents: read`. Only the publishing job receives `packages: write`. No long-lived registry PAT is introduced. Publishing remains separate from the existing CI workflow so a release does not repeat the full Linux Kubernetes integration and E2E suite; that suite remains mandatory for pull requests and branch changes.

## Helm Chart changes

Change the application image defaults in `charts/agui-harness-server/values.yaml` to:

- Control: registry `ghcr.io`, repository `wencaiwulue/harness-server-control`, tag `0.0.1`, pull policy `IfNotPresent`.
- Runner: registry `ghcr.io`, repository `wencaiwulue/harness-server-runner`, tag `0.0.1`, pull policy `IfNotPresent`.

The release-version consistency test also covers these two tags so a future application release cannot silently retain an older image tag.

`scripts/helm_e2e.sh` explicitly overrides both application images to the existing local `agui-harness-control:local` and `agui-harness-runner:local` images. `scripts/kind_e2e.sh` and the raw local Kubernetes manifests remain unchanged. Third-party dependency mirrors and `values-china.yaml` retain their existing behavior; the workflow does not silently rewrite application repositories.

## Documentation and package visibility

Update the English README, Simplified Chinese README, and Chart README with:

- The two GHCR image names and supported architectures.
- Version-tag and `latest` behavior.
- The manual tag-dispatch backfill command/procedure.
- Helm installation using the published defaults and the existing per-image overrides.

New GHCR packages are private by default even when linked to a public repository. After the first successful publish, set both packages to **Public** in GitHub Package settings, as explicitly approved for this project. Public visibility cannot be switched back to private according to GitHub's package visibility documentation. Repository linkage grants access permissions but does not itself change package visibility.

After changing visibility, verify that both multi-architecture images can be inspected and pulled without GHCR authentication. Until that check succeeds, documentation must not claim anonymous pulls are verified.

## Tests and delivery

Add regression coverage for:

- Version-tag-only automatic triggers and the manual backfill input.
- Exact tag checkout/validation, both image names, both platforms, and release/prerelease tagging behavior.
- Least-privilege GHCR permissions and absence of a long-lived registry credential.
- GHCR Chart defaults and explicit local-image overrides in Helm E2E.
- Application image tag consistency with `0.0.1` release metadata.

Run the full non-E2E suite, Ruff, mypy, Helm lint/render/package checks, and the existing Linux Kubernetes CI on the pull request. Create a pull request without automatically merging it.

Actual GHCR publication is verified only after the workflow reaches the default branch and `v0.0.1` is manually dispatched. Package visibility and anonymous pulls are separate post-publish checks; a green unit or rendering test is not evidence that images were published.
