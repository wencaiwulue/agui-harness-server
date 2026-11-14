from datetime import datetime, timezone
from agui_harness.domain import Engine, EngineEvent, RunStatus


def test_domain_contract_is_stable():
    assert Engine.CLAUDE_CODE.value == "claude_code"
    assert Engine.CODEX.value == "codex"
    assert RunStatus.INTERRUPTED.value == "interrupted"
    event = EngineEvent(
        kind="text_delta",
        payload={"text": "hello", "at": datetime.now(timezone.utc)},
    )
    assert event.kind == "text_delta"
    assert event.payload["text"] == "hello"
