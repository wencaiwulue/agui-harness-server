import pytest

from agui_harness.domain import Capability


@pytest.mark.asyncio
async def test_normal_run_emits_text_and_cleans_up(run_service, fake_execution, fake_credentials):
    from tests.factories import normal_request
    run = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    events = [event async for event in run_service.stream(run, "alice")]
    assert any(event.type == "TEXT_MESSAGE_CONTENT" for event in events)
    assert events[-1].type == "RUN_FINISHED"
    assert fake_execution.close_calls == 1
    assert fake_credentials.revoke_calls == 1
    assert fake_execution.capabilities() == {Capability.STREAMING, Capability.CANCELLATION}
