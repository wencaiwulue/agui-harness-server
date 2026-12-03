#!/usr/bin/env python3
"""Prepare build assets for offline Docker builds."""

import argparse
import re
import sys
import time
from pathlib import Path

import requests

SESSION = requests.Session()
SESSION.trust_env = False

# Constants
WHEELHOUSE_DIR = Path("wheelhouse")
DEPLOY_DIR = Path("deploy")
AMD64_FILENAME_OVERRIDES = {
    "httptools": "httptools-0.9.0-cp311-cp311-manylinux1_x86_64.manylinux_2_28_x86_64.manylinux_2_5_x86_64.whl",
}
MAX_RETRIES = 5
RETRY_DELAY = 2  # seconds


def download_file(url: str, dest: Path, expected_size: int | None = None) -> None:
    """Download with direct connections and correct Range resume semantics."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    temp_path = dest.with_suffix(dest.suffix + ".tmp")
    if dest.exists():
        if expected_size is None or dest.stat().st_size == expected_size:
            print(f"✅ {dest} already exists, skipping")
            return
        dest.unlink()

    for attempt in range(MAX_RETRIES):
        try:
            current = temp_path.stat().st_size if temp_path.exists() else 0
            headers = {"Range": f"bytes={current}-"} if current else {}
            with SESSION.get(
                url,
                headers=headers,
                stream=True,
                allow_redirects=True,
                timeout=(10, 60),
            ) as response:
                if current > 0 and response.status_code == 416:
                    temp_path.unlink()
                response.raise_for_status()
                append = current > 0 and response.status_code == 206
                if append:
                    content_range = response.headers.get("Content-Range", "")
                    if not re.fullmatch(rf"bytes {current}-\d+/(?:\d+|\*)", content_range):
                        temp_path.unlink()
                        raise ValueError("server returned an invalid Content-Range")
                with temp_path.open("ab" if append else "wb") as handle:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            handle.write(chunk)
            if expected_size is not None and temp_path.stat().st_size != expected_size:
                raise ValueError("Downloaded size does not match expected size")
            temp_path.rename(dest)
            print(f"✅ Successfully downloaded {dest}")
            return
        except (requests.RequestException, OSError, ValueError) as error:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"Failed to download {url} after {MAX_RETRIES} attempts: {error}") from error
            print(f"⚠️ Attempt {attempt + 1} failed: {type(error).__name__}, retrying")
            time.sleep(RETRY_DELAY)


def get_json(url: str) -> dict:
    """Fetch public package metadata with bounded retries and no ambient proxy."""
    for attempt in range(MAX_RETRIES):
        try:
            response = SESSION.get(url, timeout=(10, 30))
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                raise TypeError("package metadata must be an object")
            return data
        except (requests.RequestException, ValueError, TypeError) as error:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"Failed to fetch package metadata from {url}: {error}") from error
            time.sleep(RETRY_DELAY)
    raise AssertionError("unreachable")


def get_pypi_wheel_urls(arch: str = "arm64") -> list[tuple[str, Path, int]]:
    """Get exact PyPI wheels for the requested Linux architecture."""
    wheels = [
        # (package_name, wheel_path, expected_size)
        ("fastapi==0.162.7", WHEELHOUSE_DIR / "fastapi-0.162.7-py3-none-any.whl", 152411),
        ("uvicorn[standard]==0.54.0", WHEELHOUSE_DIR / "uvicorn-0.54.0-py3-none-any.whl", 87427),
        ("pydantic==2.14.3", WHEELHOUSE_DIR / "pydantic-2.14.3-py3-none-any.whl", 494071),
        ("pydantic-settings==2.16.3", WHEELHOUSE_DIR / "pydantic_settings-2.16.3-py3-none-any.whl", 82679),
        ("sqlalchemy==2.1.8", WHEELHOUSE_DIR / "sqlalchemy-2.1.8-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.manylinux_2_28_aarch64.whl", 4642069),
        ("aiosqlite==0.22.1", WHEELHOUSE_DIR / "aiosqlite-0.22.1-py3-none-any.whl", 17405),
        ("httpx==0.28.1", WHEELHOUSE_DIR / "httpx-0.28.1-py3-none-any.whl", 73517),
        ("kubernetes==33.1.0", WHEELHOUSE_DIR / "kubernetes-33.1.0-py2.py3-none-any.whl", 1941335),
        ("claude-agent-sdk==0.2.182", WHEELHOUSE_DIR / "claude_agent_sdk-0.2.182-py3-none-manylinux_2_17_aarch64.whl", 161147988),
        ("anyio==4.16.0", WHEELHOUSE_DIR / "anyio-4.16.0-py3-none-any.whl", 134521),
        ("jsonschema==4.26.0", WHEELHOUSE_DIR / "jsonschema-4.26.0-py3-none-any.whl", 90630),
        ("mcp==2.3.0", WHEELHOUSE_DIR / "mcp-2.3.0-py3-none-any.whl", 368664),
        ("sniffio==1.3.1", WHEELHOUSE_DIR / "sniffio-1.3.1-py3-none-any.whl", 10235),
        ("starlette==1.10.0", WHEELHOUSE_DIR / "starlette-1.10.0-py3-none-any.whl", 80571),
        ("typing-extensions==4.16.0", WHEELHOUSE_DIR / "typing_extensions-4.16.0-py3-none-any.whl", 45587),
        ("typing-inspection==0.4.5", WHEELHOUSE_DIR / "typing_inspection-0.4.5-py3-none-any.whl", 14874),
        ("annotated-doc==0.0.6", WHEELHOUSE_DIR / "annotated_doc-0.0.6-py3-none-any.whl", 5293),
        ("opentelemetry-api==1.45.2", WHEELHOUSE_DIR / "opentelemetry_api-1.45.2-py3-none-any.whl", 60335),
        ("certifi==2026.10.23", WHEELHOUSE_DIR / "certifi-2026.10.23-py3-none-any.whl", 135082),
        ("httpcore==1.0.9", WHEELHOUSE_DIR / "httpcore-1.0.9-py3-none-any.whl", 78784),
        ("idna==3.20", WHEELHOUSE_DIR / "idna-3.20-py3-none-any.whl", 69583),
        ("h11==0.16.0", WHEELHOUSE_DIR / "h11-0.16.0-py3-none-any.whl", 37515),
        ("six==1.17.0", WHEELHOUSE_DIR / "six-1.17.0-py2.py3-none-any.whl", 11050),
        ("python-dateutil==4.0.0", WHEELHOUSE_DIR / "python_dateutil-4.0.0-py3-none-any.whl", 92853),
        ("pyyaml==6.0.3", WHEELHOUSE_DIR / "pyyaml-6.0.3-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.manylinux_2_28_aarch64.whl", 775556),
        ("google-auth==2.62.2", WHEELHOUSE_DIR / "google_auth-2.62.2-py3-none-any.whl", 270150),
        ("websocket-client==1.9.2", WHEELHOUSE_DIR / "websocket_client-1.9.2-py3-none-any.whl", 95786),
        ("requests==2.34.2", WHEELHOUSE_DIR / "requests-2.34.2-py3-none-any.whl", 73075),
        ("requests-oauthlib==2.0.0", WHEELHOUSE_DIR / "requests_oauthlib-2.0.0-py2.py3-none-any.whl", 24179),
        ("oauthlib==4.0.1", WHEELHOUSE_DIR / "oauthlib-4.0.1-py3-none-any.whl", 161934),
        ("urllib3==2.8.0", WHEELHOUSE_DIR / "urllib3-2.8.0-py3-none-any.whl", 135717),
        ("durationpy==0.11", WHEELHOUSE_DIR / "durationpy-0.11-py3-none-any.whl", 4133),
        ("annotated-types==0.8.0", WHEELHOUSE_DIR / "annotated_types-0.8.0-py3-none-any.whl", 13427),
        ("pydantic-core==2.50.4", WHEELHOUSE_DIR / "pydantic_core-2.50.4-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.whl", 2128064),
        ("python-dotenv==1.2.4", WHEELHOUSE_DIR / "python_dotenv-1.2.4-py3-none-any.whl", 23266),
        ("greenlet==3.5.6", WHEELHOUSE_DIR / "greenlet-3.5.6-cp311-cp311-manylinux_2_24_aarch64.manylinux_2_28_aarch64.whl", 613429),
        ("click==8.5.1", WHEELHOUSE_DIR / "click-8.5.1-py3-none-any.whl", 126163),
        ("httptools==0.9.0", WHEELHOUSE_DIR / "httptools-0.9.0-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.manylinux_2_28_aarch64.whl", 498141),
        ("uvloop==0.23.0", WHEELHOUSE_DIR / "uvloop-0.23.0-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.manylinux_2_28_aarch64.whl", 3896377),
        ("watchfiles==1.3.0", WHEELHOUSE_DIR / "watchfiles-1.3.0-cp310-abi3-manylinux_2_17_aarch64.manylinux2014_aarch64.whl", 454994),
        ("websockets==17.4", WHEELHOUSE_DIR / "websockets-17.4-py3-none-any.whl", 166867),
        ("pyasn1-modules==0.4.2", WHEELHOUSE_DIR / "pyasn1_modules-0.4.2-py3-none-any.whl", 181259),
        ("cryptography==50.0.2", WHEELHOUSE_DIR / "cryptography-50.0.2-cp311-abi3-manylinux_2_28_aarch64.whl", 4738340),
        ("attrs==26.1.0", WHEELHOUSE_DIR / "attrs-26.1.0-py3-none-any.whl", 67548),
        ("jsonschema-specifications==2025.9.1", WHEELHOUSE_DIR / "jsonschema_specifications-2025.9.1-py3-none-any.whl", 18437),
        ("referencing==0.37.0", WHEELHOUSE_DIR / "referencing-0.37.0-py3-none-any.whl", 26766),
        ("rpds-py==2026.9.1", WHEELHOUSE_DIR / "rpds_py-2026.9.1-cp311-cp311-manylinux_2_17_aarch64.manylinux2014_aarch64.whl", 384112),
        ("httpx2==2.16.0", WHEELHOUSE_DIR / "httpx2-2.16.0-py3-none-any.whl", 97880),
        ("mcp-types==2.3.0", WHEELHOUSE_DIR / "mcp_types-2.3.0-py3-none-any.whl", 69108),
        ("pyjwt==2.15.1", WHEELHOUSE_DIR / "pyjwt-2.15.1-py3-none-any.whl", 33860),
        ("python-multipart==0.0.33", WHEELHOUSE_DIR / "python_multipart-0.0.33-py3-none-any.whl", 32253),
        ("sse-starlette==3.7.0", WHEELHOUSE_DIR / "sse_starlette-3.7.0-py3-none-any.whl", 18432),
        ("tzdata==2026.6", WHEELHOUSE_DIR / "tzdata-2026.6-py2.py3-none-any.whl", 348210),
        ("charset-normalizer==3.5.2", WHEELHOUSE_DIR / "charset_normalizer-3.5.2-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.manylinux_2_28_aarch64.whl", 259280),
        ("cffi==2.1.1", WHEELHOUSE_DIR / "cffi-2.1.1-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.whl", 218716),
        ("httpcore2==2.16.0", WHEELHOUSE_DIR / "httpcore2-2.16.0-py3-none-any.whl", 85070),
        ("truststore==0.10.5", WHEELHOUSE_DIR / "truststore-0.10.5-py3-none-any.whl", 19017),
        ("pyasn1==0.6.5", WHEELHOUSE_DIR / "pyasn1-0.6.5-py3-none-any.whl", 84807),
        ("pycparser==3.12", WHEELHOUSE_DIR / "pycparser-3.12-py3-none-any.whl", 62600),
        # Always-on dependencies
        ("temporalio==1.36.1", WHEELHOUSE_DIR / "temporalio-1.36.1-cp311-abi3-manylinux_2_17_aarch64.manylinux2014_aarch64.whl", 14106450),
        ("psycopg==3.3.9", WHEELHOUSE_DIR / "psycopg-3.3.9-py3-none-any.whl", 219041),
        ("pgvector==0.5.1", WHEELHOUSE_DIR / "pgvector-0.5.1-py3-none-any.whl", 31056),
        ("croniter==6.2.4", WHEELHOUSE_DIR / "croniter-6.2.4-py3-none-any.whl", 46677),
        ("nexus-rpc==1.5.0", WHEELHOUSE_DIR / "nexus_rpc-1.5.0-py3-none-any.whl", 30406),
        ("protobuf==7.36.2", WHEELHOUSE_DIR / "protobuf-7.36.2-cp310-abi3-manylinux2014_aarch64.whl", 344219),
        ("types-protobuf==7.35.1.20260906", WHEELHOUSE_DIR / "types_protobuf-7.35.1.20260906-py3-none-any.whl", 86419),
    ]
    output_dir = WHEELHOUSE_DIR if arch == "arm64" else Path(f"wheelhouse-{arch}")
    return [
        (
            package,
            output_dir / (
                path.name
                if arch == "arm64"
                else AMD64_FILENAME_OVERRIDES.get(
                    package.partition("==")[0].split("[", 1)[0],
                    path.name.replace("aarch64", "x86_64"),
                )
            ),
            size,
        )
        for package, path, size in wheels
    ]


def main() -> int:
    """Main function."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", choices=("arm64", "amd64"), default="arm64")
    args = parser.parse_args()
    print(f"🚀 Preparing build assets for Linux {args.arch}...")

    wheelhouse_dir = WHEELHOUSE_DIR if args.arch == "arm64" else Path(f"wheelhouse-{args.arch}")
    # Dockerfiles always copy the default directory, even for amd64 builds.
    WHEELHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    wheelhouse_dir.mkdir(parents=True, exist_ok=True)
    DEPLOY_DIR.mkdir(parents=True, exist_ok=True)

    # Download PyPI wheels
    print("\n📦 Downloading PyPI wheels...")
    for package, path, size in get_pypi_wheel_urls(args.arch):
        try:
            # Get wheel URL from PyPI
            package_name, _, version = package.partition("==")
            package_name = package_name.split("[", 1)[0]
            pypi_url = f"https://pypi.org/pypi/{package_name}/{version}/json"

            data = get_json(pypi_url)

            # Match the exact wheel required by the build; never substitute a
            # different Python ABI or platform artifact under the same filename.
            wheel_url = None
            for release in data["urls"]:
                if release["packagetype"] == "bdist_wheel" and release["filename"] == path.name:
                    wheel_url = release["url"]
                    break

            if wheel_url is None:
                print(f"❌ Could not find wheel for {package}")
                return 1

            # Download using the found URL
            download_file(wheel_url, path)

        except (OSError, ValueError, TypeError, AttributeError, LookupError, RuntimeError, requests.RequestException) as e:
            print(f"❌ Failed to process {package}: {e}")
            return 1

    print("\n✅ All assets prepared! You can now build the Docker images.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
