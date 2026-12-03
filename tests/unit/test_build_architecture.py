import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("prepare_build_assets", ROOT / "scripts" / "prepare-build-assets.py")
assert spec is not None and spec.loader is not None
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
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


def test_native_dockerfiles_use_targetarch_and_scope_codex_to_harness():
    for name, command in (
        ("control-plane", "agui_harness.api.app"),
        ("harness", "agui_harness.temporal.worker"),
        ("sandbox", "agui_harness.sandbox.app"),
    ):
        content = (ROOT / "deploy" / f"{name}.Dockerfile").read_text()
        assert "ARG TARGETARCH" in content
        assert "ARG TARGETARCH=" not in content
        assert "COPY wheelhouse-amd64 ./wheelhouse-amd64" in content
        assert command in content
        if name == "harness":
            assert "@openai/codex" in content
        else:
            assert "codex" not in content.lower()


def test_kind_scripts_select_gvisor_for_host_architecture():
    for script in ("helm_e2e.sh",):
        content = (ROOT / "scripts" / script).read_text()
        assert "case \"$(uname -m)\"" in content
        assert "x86_64) GVISOR_ARCH=x86_64" in content
        assert "arm64|aarch64) GVISOR_ARCH=aarch64" in content
        assert "gvisor-${GVISOR_ARCH}.tar.zst" in content


def test_ci_runs_native_linux_kubernetes_helm_e2e_without_duplicate_legacy_run():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert "Linux Kubernetes integration and E2E" in workflow
    assert "runs-on: ubuntu-latest" in workflow
    assert "uses: helm/kind-action@v1" in workflow
    assert ".venv/bin/python scripts/prepare-build-assets.py --arch amd64" in workflow
    assert "helm dependency build charts/agui-harness-server" in workflow
    assert "run: scripts/helm_e2e.sh" in workflow
    assert "run: scripts/kind_e2e.sh" not in workflow


def test_prepare_always_creates_default_wheelhouse_without_codex_download():
    source = (ROOT / "scripts" / "prepare-build-assets.py").read_text()
    assert 'WHEELHOUSE_DIR.mkdir(parents=True, exist_ok=True)' in source
    assert "CODEX_URL" not in source
    assert "get_codex_asset" not in source


def test_ci_runs_real_postgresql_contract_tests():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert 'AH_RUN_POSTGRES_TESTS: "1"' in workflow


def test_native_harness_and_sandbox_images_and_mock_tool_contract():
    harness = (ROOT / "deploy" / "harness.Dockerfile").read_text()
    sandbox = (ROOT / "deploy" / "sandbox.Dockerfile").read_text()
    assert 'CMD ["python", "-m", "agui_harness.temporal.worker"]' in harness
    assert 'CMD ["python", "-m", "agui_harness.sandbox.app"]' in sandbox
    assert "codex-" not in harness
    mock = (ROOT / "src" / "agui_harness" / "testing" / "mock_upstream.py").read_text()
    assert '"name": "mcp__workspace__workspace_write"' in mock
    deployment = (ROOT / "deploy" / "mock-upstream.yaml").read_text()
    assert "image: agui-harness-harness:local" in deployment
