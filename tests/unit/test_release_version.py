import re
import tomllib
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_v0_0_1_release_metadata_is_consistent():
    with (ROOT / "pyproject.toml").open("rb") as stream:
        project_version = tomllib.load(stream)["project"]["version"]
    chart = yaml.safe_load((ROOT / "charts" / "agui-harness-server" / "Chart.yaml").read_text())
    values = yaml.safe_load((ROOT / "charts" / "agui-harness-server" / "values.yaml").read_text())
    codex_source = (ROOT / "src" / "agui_harness" / "runner" / "drivers" / "codex.py").read_text()
    client_version = re.search(r'"clientInfo": \{"name": "agui-harness", "version": "([^"]+)"\}', codex_source)
    assert client_version is not None
    assert values["images"]["control"]["tag"] == project_version
    assert values["images"]["runner"]["tag"] == project_version
    assert project_version == chart["version"] == chart["appVersion"] == client_version.group(1) == "0.0.1"
    assert (ROOT / "docs" / "releases" / "v0.0.1.md").exists()
