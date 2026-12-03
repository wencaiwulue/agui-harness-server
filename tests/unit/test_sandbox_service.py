import asyncio

import pytest

from agui_harness.sandbox.app import create_sandbox_app
from agui_harness.sandbox.service import SandboxService


@pytest.fixture
def service(tmp_path):
    return SandboxService(tmp_path / "workspace", bash_timeout=2)


@pytest.mark.asyncio
async def test_file_tools_are_real_and_workspace_scoped(service):
    await service.execute("write", {"file_path": "src/a.txt", "content": "hello\nworld\n"}, "write-1")
    await service.execute("edit", {"file_path": "src/a.txt", "old_string": "world", "new_string": "there"}, "edit-1")
    read = await service.execute("read", {"file_path": "src/a.txt"}, "read-1")
    assert read["content"][0]["text"] == "hello\nthere\n"
    glob = await service.execute("glob", {"pattern": "**/*.txt"}, "glob-1")
    assert glob["content"][0]["text"] == "src/a.txt"
    grep = await service.execute("grep", {"pattern": "there", "output_mode": "content"}, "grep-1")
    assert "src/a.txt:2:there" in grep["content"][0]["text"]


@pytest.mark.asyncio
async def test_paths_cannot_escape_workspace(service, tmp_path):
    outside = tmp_path / "outside.txt"
    outside.write_text("private")
    for value in (str(outside), "../outside.txt", "/etc/passwd"):
        result = await service.execute("read", {"file_path": value}, f"bad-{value}")
        assert result["is_error"] is True
        assert "private" not in result["content"][0]["text"]
        assert str(outside) not in result["content"][0]["text"]


@pytest.mark.asyncio
async def test_bash_uses_workspace_and_sanitized_environment(service):
    result = await service.execute(
        "bash",
        {"command": "printf '%s:%s' \"$PWD\" \"${SANDBOX_TOKEN:-missing}\""},
        "bash-1",
    )
    text = result["content"][0]["text"]
    assert text.endswith(":missing")
    assert "/workspace" in text
    assert result["is_error"] is False


@pytest.mark.parametrize("command", ["printf ok", ["printf", "ok"]])
@pytest.mark.asyncio
async def test_codex_exec_command_uses_sandbox_bash(service, command):
    result = await service.execute("exec_command", {"command": command}, "codex-exec-1")
    assert result["content"][0]["text"] == "ok"
    assert result["is_error"] is False


@pytest.mark.asyncio
async def test_codex_exec_command_accepts_app_server_cmd_alias(service):
    result = await service.execute("exec_command", {"cmd": "printf ok"}, "codex-exec-2")
    assert result["content"][0]["text"] == "ok"
    assert result["is_error"] is False


@pytest.mark.asyncio
async def test_same_idempotency_key_replays_cached_result(service):
    first = await service.execute("write", {"file_path": "once.txt", "content": "first"}, "same-key")
    second = await service.execute("write", {"file_path": "once.txt", "content": "second"}, "same-key")
    assert first == second
    read = await service.execute("read", {"file_path": "once.txt"}, "read-once")
    assert read["content"][0]["text"] == "first"


@pytest.mark.asyncio
async def test_concurrent_duplicate_bash_executes_once(service):
    command = "printf x >> counter.txt; sleep 0.1"
    await asyncio.gather(*(service.execute("bash", {"command": command}, "same-bash") for _ in range(5)))
    read = await service.execute("read", {"file_path": "counter.txt"}, "read-counter")
    assert read["content"][0]["text"] == "x"


@pytest.mark.asyncio
async def test_timeout_and_cancel_have_safe_terminal_results(service):
    timeout = await service.execute("bash", {"command": "sleep 5", "timeout": 1}, "timeout-1")
    assert timeout["is_error"] is True
    assert timeout["content"][0]["text"] == "command timed out"

    task = asyncio.create_task(service.execute("bash", {"command": "sleep 5"}, "cancel-1"))
    for _ in range(50):
        if "cancel-1" in service.processes:
            break
        await asyncio.sleep(0.01)
    assert await service.cancel("cancel-1") is True
    result = await task
    assert result["is_error"] is True
    assert result["content"][0]["text"] == "command cancelled"


def test_app_auth_lease_and_health(tmp_path):
    app = create_sandbox_app(
        token="internal-token",
        workspace=tmp_path / "workspace",
        lease="lease-1",
        generation="generation-1",
    )
    from fastapi.testclient import TestClient

    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        payload = {
            "tool": "write",
            "input": {"file_path": "app.txt", "content": "ok"},
            "idempotency_key": "app-write-1",
            "lease": "lease-1",
            "generation": "generation-1",
        }
        assert client.post("/v1/tools/execute", json=payload).status_code == 401
        wrong = client.post(
            "/v1/tools/execute",
            json={**payload, "lease": "other"},
            headers={"Authorization": "Bearer internal-token"},
        )
        assert wrong.status_code == 403
        response = client.post(
            "/v1/tools/execute",
            json=payload,
            headers={"Authorization": "Bearer internal-token"},
        )
        assert response.status_code == 200
        assert response.json()["is_error"] is False
        read = client.post(
            "/v1/tools/execute",
            json={
                "tool": "read",
                "input": {"file_path": "app.txt"},
                "idempotency_key": "app-read-1",
                "lease": "lease-1",
                "generation": "generation-1",
            },
            headers={"Authorization": "Bearer internal-token"},
        )
        assert read.json()["content"][0]["text"] == "ok"
