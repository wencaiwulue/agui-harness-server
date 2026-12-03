import tomllib
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_v0_1_1_release_metadata_is_consistent():
    with (ROOT / "pyproject.toml").open("rb") as stream:
        project_version = tomllib.load(stream)["project"]["version"]
    chart = yaml.safe_load((ROOT / "charts" / "agui-harness-server" / "Chart.yaml").read_text())
    values = yaml.safe_load((ROOT / "charts" / "agui-harness-server" / "values.yaml").read_text())
    assert values["images"]["control"]["tag"] == project_version
    assert values["images"]["harness"]["tag"] == project_version
    assert values["images"]["sandbox"]["tag"] == project_version
    assert project_version == chart["version"] == chart["appVersion"] == "0.1.1"
    assert (ROOT / "docs" / "releases" / "v0.1.1.md").exists()
