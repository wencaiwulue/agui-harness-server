import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("prepare_build_assets", ROOT / "scripts" / "prepare-build-assets.py")
assert spec is not None and spec.loader is not None
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
CODEX_URL = module.CODEX_URL
get_pypi_wheel_urls = module.get_pypi_wheel_urls


def test_amd64_assets_are_separate_and_use_exact_platform_names():
    arm64 = get_pypi_wheel_urls("arm64")
    amd64 = get_pypi_wheel_urls("amd64")
    assert len(arm64) == len(amd64) > 50
    assert all(path.parent.name == "wheelhouse" for _, path, _ in arm64)
    assert all(path.parent.name == "wheelhouse-amd64" for _, path, _ in amd64)
    assert any("aarch64" in path.name for _, path, _ in arm64)
    assert any("x86_64" in path.name for _, path, _ in amd64)
    assert all("aarch64" not in path.name for _, path, _ in amd64)
    httptools = next(path.name for package, path, _ in amd64 if package == "httptools==0.9.0")
    assert httptools == "httptools-0.9.0-cp311-cp311-manylinux1_x86_64.manylinux_2_28_x86_64.manylinux_2_5_x86_64.whl"


def test_runner_build_selects_codex_and_wheels_by_target_arch():
    dockerfile = (ROOT / "deploy" / "runner.Dockerfile").read_text()
    assert "ARG TARGETARCH" in dockerfile
    assert "ARG TARGETARCH=" not in dockerfile
    assert 'if [ "$TARGETARCH" = "arm64" ]; then asset_arch=aarch64' in dockerfile
    assert 'elif [ "$TARGETARCH" = "amd64" ]; then asset_arch=x86_64' in dockerfile
    assert "COPY wheelhouse-amd64 ./wheelhouse-amd64" in dockerfile
    assert "--find-links=/opt/app/wheelhouse-amd64" in dockerfile
    control_dockerfile = (ROOT / "deploy" / "control-plane.Dockerfile").read_text()
    assert "ARG TARGETARCH" in control_dockerfile
    assert "COPY wheelhouse-amd64 ./wheelhouse-amd64" in control_dockerfile
    assert "--find-links=/opt/app/wheelhouse-amd64" in control_dockerfile
    assert CODEX_URL.format(arch="x86_64").endswith("codex-x86_64-unknown-linux-musl.tar.gz")


def test_kind_scripts_select_gvisor_for_host_architecture():
    for script in ("kind_e2e.sh", "helm_e2e.sh"):
        content = (ROOT / "scripts" / script).read_text()
        assert "case \"$(uname -m)\"" in content
        assert "x86_64) GVISOR_ARCH=x86_64" in content
        assert "arm64|aarch64) GVISOR_ARCH=aarch64" in content
        assert "gvisor-${GVISOR_ARCH}.tar.zstd" in content


def test_ci_starts_kubernetes_and_runs_linux_integration_and_e2e():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert "Linux Kubernetes integration and E2E" in workflow
    assert "runs-on: ubuntu-latest" in workflow
    assert "uses: helm/kind-action@v1" in workflow
    assert "python -m venv .venv" in workflow
    assert ".venv/bin/python scripts/prepare-build-assets.py --arch amd64" in workflow
    assert "helm dependency build charts/agui-harness-server" in workflow
    assert "scripts/kind_e2e.sh" in workflow
    assert "scripts/helm_e2e.sh" in workflow


def test_prepare_always_creates_default_wheelhouse():
    source = (ROOT / "scripts" / "prepare-build-assets.py").read_text()
    assert 'WHEELHOUSE_DIR.mkdir(parents=True, exist_ok=True)' in source
    assert "download_file(codex_url, codex_path)" in source


def test_codex_download_uses_official_architecture_names():
    expected = {"arm64": "aarch64", "amd64": "x86_64"}
    for arch, asset_arch in expected.items():
        url, path = module.get_codex_asset(arch)
        filename = f"codex-{asset_arch}-unknown-linux-musl.tar.gz"
        assert url.endswith(f"/{filename}")
        assert path == module.DEPLOY_DIR / filename


def test_helm_e2e_explicitly_uses_local_application_images():
    content = (ROOT / "scripts" / "helm_e2e.sh").read_text()
    for component in ("control", "runner"):
        assert f"--set images.{component}.registry=" in content
        assert f"--set images.{component}.repository=agui-harness-{component}" in content
        assert f"--set images.{component}.tag=local" in content


def test_ci_runs_real_postgresql_contract_tests():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert 'AH_RUN_POSTGRES_TESTS: "1"' in workflow
