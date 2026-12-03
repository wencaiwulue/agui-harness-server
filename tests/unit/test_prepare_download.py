import importlib.util
from pathlib import Path

import pytest
import requests

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("prepare_build_assets", ROOT / "scripts" / "prepare-build-assets.py")
assert spec is not None and spec.loader is not None
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class Response:
    def __init__(self, body=b"", status_code=200, payload=None, headers=None):
        self.body = body
        self.status_code = status_code
        self.payload = payload
        self.headers = headers or {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size):
        yield self.body

    def json(self):
        return self.payload


def test_partial_download_appends_only_for_206(tmp_path, monkeypatch):
    target = tmp_path / "asset.bin"
    target.with_suffix(".bin.tmp").write_bytes(b"old-")
    monkeypatch.setattr(
        module.SESSION,
        "get",
        lambda *args, **kwargs: Response(b"new", 206, headers={"Content-Range": "bytes 4-6/7"}),
    )
    module.download_file("https://example.invalid/asset", target)
    assert target.read_bytes() == b"old-new"


def test_range_ignored_restarts_instead_of_corrupting(tmp_path, monkeypatch):
    target = tmp_path / "asset.bin"
    target.with_suffix(".bin.tmp").write_bytes(b"stale")
    monkeypatch.setattr(module.SESSION, "get", lambda *args, **kwargs: Response(b"fresh", 200))
    module.download_file("https://example.invalid/asset", target)
    assert target.read_bytes() == b"fresh"


def test_mismatched_content_range_restarts_download(tmp_path, monkeypatch):
    target = tmp_path / "asset.bin"
    target.with_suffix(".bin.tmp").write_bytes(b"old-")
    responses = iter(
        [
            Response(b"bad", 206, headers={"Content-Range": "bytes 0-2/7"}),
            Response(b"fresh", 200),
        ]
    )
    requests_seen = []

    def get(*args, **kwargs):
        requests_seen.append(kwargs["headers"])
        return next(responses)

    monkeypatch.setattr(module.SESSION, "get", get)
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    module.download_file("https://example.invalid/asset", target)
    assert target.read_bytes() == b"fresh"
    assert requests_seen == [{"Range": "bytes=4-"}, {}]


def test_unsatisfiable_range_discards_partial_and_restarts(tmp_path, monkeypatch):
    target = tmp_path / "asset.bin"
    target.with_suffix(".bin.tmp").write_bytes(b"stale")
    responses = iter([Response(status_code=416), Response(b"fresh", 200)])
    requests_seen = []

    def get(*args, **kwargs):
        requests_seen.append(kwargs["headers"])
        return next(responses)

    monkeypatch.setattr(module.SESSION, "get", get)
    module.download_file("https://example.invalid/asset", target)
    assert target.read_bytes() == b"fresh"
    assert requests_seen == [{"Range": "bytes=5-"}, {}]


def test_terminal_download_error_preserves_cause(tmp_path, monkeypatch):
    monkeypatch.setattr(module.SESSION, "get", lambda *args, **kwargs: Response(status_code=404))
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        module.download_file("https://example.invalid/missing", tmp_path / "asset.bin")


def test_pypi_metadata_uses_bounded_retries(monkeypatch):
    calls = []

    def get(*args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise requests.ConnectionError("temporary")
        return Response(payload={"urls": []})

    monkeypatch.setattr(module.SESSION, "get", get)
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    assert module.get_json("https://pypi.org/pypi/example/json") == {"urls": []}
    assert len(calls) == 2
    assert module.SESSION.trust_env is False


def test_terminal_metadata_error_preserves_cause(monkeypatch):
    monkeypatch.setattr(module.SESSION, "get", lambda *args, **kwargs: Response(status_code=404))
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        module.get_json("https://pypi.org/pypi/missing/json")
