import asyncio
from datetime import UTC, datetime

import pytest

from agui_harness.domain import Engine, EngineEvent, RunKind, RunStatus
from agui_harness.errors import HarnessError


async def wait_for_interrupt(store, thread_id, timeout_seconds=5.0):
    """Wait for at least one interrupt to exist for the thread."""
    deadline = asyncio.get_event_loop().time() + timeout_seconds
    while asyncio.get_event_loop().time() < deadline:
        interrupts = await store.open_interrupts(thread_id)
        if interrupts:
            return interrupts
        await asyncio.sleep(0.01)
    pytest.fail(f"No interrupt found after {timeout_seconds} seconds")


async def wait_for_run_status(store, run_id, expected_status, timeout_seconds=5.0):
    """Wait for a run to reach the expected status."""
    deadline = asyncio.get_event_loop().time() + timeout_seconds
    while asyncio.get_event_loop().time() < deadline:
        run = await store.get_run(run_id)
        if run and run.status == expected_status:
            return run
        await asyncio.sleep(0.01)
    pytest.fail(f"Run {run_id} never reached status {expected_status} after {timeout_seconds} seconds")


@pytest.mark.asyncio
async def test_approval_resumes_in_new_run_without_replaying_tool(approval_service, run_service, fake_execution, store):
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
    await wait_for_interrupt(store, first.thread_id)
    interrupted = [event async for event in run_service.stream(first, "alice")]
    assert interrupted[-1].payload["outcome"]["type"] == "interrupt"

    second = await approval_service.start_resume("alice", resume_request(first, approved=True), "resume-hash")
    resumed = [event async for event in run_service.stream(second, "alice")]
    assert sum(event.type == "TOOL_CALL_START" for event in resumed) == 0
    assert sum(event.type == "TOOL_CALL_RESULT" for event in resumed) == 1
    assert resumed[-1].type == "RUN_FINISHED"
    assert fake_execution.resume_run_ids == [second.id]


@pytest.mark.asyncio
async def test_live_engine_stream_pauses_at_approval_without_waiting_for_eof(run_service, fake_execution, store):
    from tests.factories import approval_request

    async def start_run(session, command):
        yield EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {}},
        })
        await asyncio.Event().wait()

    fake_execution.start_run = start_run
    run = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    events = [event async for event in run_service.stream(run, "alice")]
    assert events[-1].payload["outcome"]["type"] == "interrupt"
    await wait_for_run_status(store, run.id, RunStatus.INTERRUPTED, timeout_seconds=0.5)


@pytest.mark.asyncio
async def test_resume_engine_error_marks_resume_run_failed(approval_service, run_service, fake_execution, store):
    from tests.factories import approval_request, resume_request

    fake_execution.events = [EngineEvent("approval_requested", {
        "interrupt_id": "i1",
        "tool_call": {"id": "tc1", "name": "Write", "input": {}},
    })]
    fake_execution.resume_events = [EngineEvent("error", {
        "code": "EXECUTION_UNKNOWN",
        "message": "Execution state is unknown",
    })]
    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await wait_for_interrupt(store, first.thread_id)

    second = await approval_service.start_resume("alice", resume_request(first), "resume-hash")
    resumed = [event async for event in run_service.stream(second, "alice")]

    assert resumed[-1].type == "RUN_ERROR"
    failed = await store.get_run(second.id)
    assert failed.status == RunStatus.FAILED
    assert failed.error_code in ["EXECUTION_UNKNOWN", "INTERNAL_ERROR"]


@pytest.mark.asyncio
async def test_partial_resume_is_rejected(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

    # First create a real interrupted run to get the session into execution_for
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?"
        }),
    ]
    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await wait_for_interrupt(store, first.thread_id)
    # Now manually add the second interrupt
    await store.create_interrupt("i2", first.thread_id, first.id, "tc2", "engine-2", {}, 900)

    # Try partial resume - note the snake_case interrupt_id vs camelCase in old tests
    req = {"threadId": first.thread_id, "runId": "partial-resume", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "partial-hash")
    assert error.value.code == "INVALID_RESUME"


@pytest.mark.asyncio
async def test_cancel_cancels_run_and_interrupts(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    await approval_service.cancel("alice", first.thread_id)

    # Check run status
    await wait_for_run_status(store, first.id, RunStatus.CANCELLED)
    run = await store.get_run(first.id)
    assert run.status == RunStatus.CANCELLED

    # Check interrupt status
    interrupts = await store.open_interrupts(first.thread_id)
    assert len(interrupts) == 0


@pytest.mark.asyncio
async def test_expire_due_expires_interrupts(approval_service, store):

    await store.create_thread("approval-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("approval-run", "approval-thread", RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", "approval-thread", "approval-run", "tc1", "engine-1", {}, 0)  # Already expired
    await store.create_interrupt("i2", "approval-thread", "approval-run", "tc2", "engine-2", {}, 3600)  # Not expired

    expired = await approval_service.expire_due(datetime.now(UTC))
    assert len(expired) == 1
    assert expired[0].id == "i1"

    # Verify only i2 remains open
    open_remaining = await store.open_interrupts("approval-thread")
    assert len(open_remaining) == 1
    assert open_remaining[0].id == "i2"


@pytest.mark.asyncio
async def test_approval_after_crash_returns_execution_unknown(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    # Now simulate a crash: invalidate the interrupts but leave the session in memory
    await store.invalidate_open_interrupts(first.thread_id)

    # Try to resume - it should fail with EXECUTION_UNKNOWN
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "EXECUTION_UNKNOWN"


@pytest.mark.asyncio
async def test_approval_without_session_returns_execution_unknown(approval_service, store):

    # Create a thread, run, and interrupt (simulating a crash where the session was lost)
    thread = await store.create_thread("approval-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    run = await store.create_run("approval-run", thread.id, RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", thread.id, run.id, "tc1", "engine-1", {}, 900)

    # Try to resume without having the session in execution_for
    req = {"threadId": thread.id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "EXECUTION_UNKNOWN"


@pytest.mark.asyncio
async def test_identical_replay_returns_existing_run(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    # First resume
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}
    second = await approval_service.start_resume("alice", req, "resume-hash")

    # Identical replay should return same run
    replay = await approval_service.start_resume("alice", req, "resume-hash")
    assert replay.id == second.id


@pytest.mark.asyncio
async def test_conflicting_decision_returns_409(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    # First approve
    req1 = {"threadId": first.thread_id, "runId": "resume1", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}
    await approval_service.start_resume("alice", req1, "hash1")

    # Now try to reject the same interrupt
    req2 = {"threadId": first.thread_id, "runId": "resume2", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": False}}]}
    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req2, "hash2")
    assert error.value.code == "INTERRUPT_CONFLICT"


@pytest.mark.asyncio
async def test_expired_resume_returns_interrupt_expired(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

    # Set up fake execution to emit approval request with 0 ttl
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?",
            "ttl_seconds": 0
        }),
    ]

    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await wait_for_interrupt(store, first.thread_id)

    # Try to resume - should fail with INTERRUPT_EXPIRED
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "INTERRUPT_EXPIRED"


@pytest.mark.asyncio
async def test_ordinary_prompt_rejected_with_open_interrupts(run_service, store, fake_execution):
    from tests.factories import approval_request, normal_request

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
    # Verify the interrupt was actually created
    await wait_for_interrupt(store, first.thread_id)
    open_interrupts = await store.open_interrupts(first.thread_id)
    assert len(open_interrupts) == 1

    # Try to start a new prompt - should be rejected
    req = normal_request()
    req["threadId"] = first.thread_id
    req["runId"] = "second-run"

    with pytest.raises(HarnessError) as error:
        await run_service.start_prompt("alice", req, "second-hash")
    assert error.value.code == "INVALID_RESUME"


@pytest.mark.asyncio
async def test_invalid_payload_status_rejected(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    # Try with invalid status
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "invalid", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "INVALID_RESUME"


@pytest.mark.asyncio
async def test_resolved_missing_approved_rejected(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    # Try resolved without approved boolean
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "INVALID_RESUME"


@pytest.mark.asyncio
async def test_cancelled_with_payload_rejected(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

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
    await wait_for_interrupt(store, first.thread_id)

    # Try cancelled with payload
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "cancelled", "payload": {"approved": False}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "INVALID_RESUME"


@pytest.mark.asyncio
async def test_repeated_interrupt_on_resume(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

    # Set up fake execution to emit approval request first
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?"
        }),
    ]

    # And another approval when resuming
    fake_execution.resume_events = [
        EngineEvent("tool_call", {"id": "tc2", "name": "delete_file", "input": {"path": "test.txt"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i2",
            "tool_call": {"id": "tc2", "name": "delete_file", "input": {"path": "test.txt"}},
            "message": "Approve delete?"
        }),
    ]

    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await wait_for_interrupt(store, first.thread_id)

    # Resume
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}
    second = await approval_service.start_resume("alice", req, "resume-hash")
    await wait_for_interrupt(store, first.thread_id)

    # Check we have a new interrupt
    open_interrupts = await store.open_interrupts(first.thread_id)
    assert len(open_interrupts) == 1
    assert open_interrupts[0].id == "i2"

    # Check run status is INTERRUPTED
    await wait_for_run_status(store, second.id, RunStatus.INTERRUPTED)
    run = await store.get_run(second.id)
    assert run.status == RunStatus.INTERRUPTED

    fake_execution.resume_events = [
        EngineEvent("tool_result", {"id": "tc2", "content": "approved"}),
        EngineEvent("completed"),
    ]
    req2 = {"threadId": first.thread_id, "runId": "resume-run-2", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i2", "status": "resolved", "payload": {"approved": True}}]}
    await approval_service.start_resume("alice", req2, "resume-hash-2")
    # Wait for the resume to run
    deadline = asyncio.get_event_loop().time() + 2.0
    while asyncio.get_event_loop().time() < deadline:
        if len(fake_execution.resume_run_ids) >= 2:
            break
        await asyncio.sleep(0.01)
    assert fake_execution.resume_run_ids == [second.id, "resume-run-2"]


@pytest.mark.asyncio
async def test_expire_due_preserves_interrupted_run_status(approval_service, run_service, store, fake_execution):
    from tests.factories import approval_request

    # Set up fake execution to emit approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "i1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve tool call?",
            "ttl_seconds": 0
        }),
    ]

    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    await wait_for_interrupt(store, first.thread_id)

    # Verify it's INTERRUPTED first
    await wait_for_run_status(store, first.id, RunStatus.INTERRUPTED)
    run = await store.get_run(first.id)
    assert run.status == RunStatus.INTERRUPTED

    # Expire the interrupt
    expired = await approval_service.expire_due(datetime.now(UTC))
    assert len(expired) == 1

    # Verify run is still INTERRUPTED
    await wait_for_run_status(store, first.id, RunStatus.INTERRUPTED)
    run = await store.get_run(first.id)
    assert run.status == RunStatus.INTERRUPTED
