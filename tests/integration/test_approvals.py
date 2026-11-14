import pytest
import asyncio
from agui_harness.domain import EngineEvent


@pytest.mark.asyncio
async def test_approval_resumes_in_new_run_without_replaying_tool(approval_service, run_service, fake_execution):
    from tests.factories import approval_request, resume_request

    # Set up fake execution to emit approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?"
        }),
    ]

    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    interrupted = [event async for event in run_service.stream(first, "alice")]
    assert interrupted[-1].payload["outcome"]["type"] == "interrupt"

    second = await approval_service.start_resume("alice", resume_request(first, approved=True), "resume-hash")
    resumed = [event async for event in run_service.stream(second, "alice")]
    assert sum(event.type == "TOOL_CALL_START" for event in resumed) == 0
    assert sum(event.type == "TOOL_CALL_RESULT" for event in resumed) == 1
    assert resumed[-1].type == "RUN_FINISHED"


@pytest.mark.asyncio
async def test_partial_resume_is_rejected(approval_service, store, run_service, fake_execution):
    from tests.factories import partial_resume, approval_request
    from agui_harness.domain import Engine, RunKind, EngineEvent
    from agui_harness.errors import HarnessError

    # First create a real interrupted run to get the session into execution_for
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?"
        }),
    ]
    # Start the run which will create the interrupt and session
    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await asyncio.sleep(0.05)
    # Now manually add the second interrupt
    await store.create_interrupt("i2", first.thread_id, first.id, "tc2", "engine-2", {}, 900)

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", partial_resume(), "partial-hash")
    assert error.value.code == "INVALID_RESUME"


@pytest.mark.asyncio
async def test_cancel_cancels_run_and_interrupts(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request
    from agui_harness.domain import RunStatus, InterruptStatus

    # Set up fake execution to emit approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?"
        }),
    ]

    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    # Wait for interrupt to be created
    await asyncio.sleep(0.05)

    await approval_service.cancel("alice", first.thread_id)

    # Check run status
    run = await store.get_run(first.id)
    assert run.status == RunStatus.CANCELLED

    # Check interrupt status
    interrupts = await store.open_interrupts(first.thread_id)
    assert len(interrupts) == 0


@pytest.mark.asyncio
async def test_expire_due_expires_interrupts(approval_service, store):
    from datetime import datetime, timedelta, timezone
    from agui_harness.domain import Engine, RunKind, InterruptStatus

    await store.create_thread("approval-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("approval-run", "approval-thread", RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", "approval-thread", "approval-run", "tc1", "engine-1", {}, 0)  # Already expired
    await store.create_interrupt("i2", "approval-thread", "approval-run", "tc2", "engine-2", {}, 3600)  # Not expired

    expired = await approval_service.expire_due(datetime.now(timezone.utc))
    assert len(expired) == 1
    assert expired[0].id == "i1"

    # Verify only i2 remains open
    open_remaining = await store.open_interrupts("approval-thread")
    assert len(open_remaining) == 1
    assert open_remaining[0].id == "i2"


@pytest.mark.asyncio
async def test_approval_after_crash_returns_execution_unknown(approval_service, store, run_service, fake_execution):
    from tests.factories import approval_request
    from agui_harness.domain import Engine, RunKind, InterruptStatus, EngineEvent
    from agui_harness.errors import HarnessError

    # Set up fake execution to emit approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?"
        }),
    ]

    # Start a run that gets interrupted
    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await asyncio.sleep(0.05)

    # Now simulate a crash: invalidate the interrupts but leave the session in memory
    await store.invalidate_open_interrupts(first.thread_id)

    # Try to resume - it should fail with EXECUTION_UNKNOWN because there are no open interrupts
    # but the session still exists
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interruptId": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "EXECUTION_UNKNOWN"


@pytest.mark.asyncio
async def test_approval_without_session_returns_execution_unknown(approval_service, store):
    from agui_harness.domain import Engine, RunKind
    from agui_harness.errors import HarnessError

    # Create a thread, run, and interrupt (simulating a crash where the session was lost)
    thread = await store.create_thread("approval-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    run = await store.create_run("approval-run", thread.id, RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", thread.id, run.id, "tc1", "engine-1", {}, 900)

    # Try to resume without having the session in execution_for
    req = {"threadId": thread.id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interruptId": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "EXECUTION_UNKNOWN"
