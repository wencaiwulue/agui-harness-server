import pytest
import asyncio
from datetime import datetime, timedelta, timezone
from agui_harness.domain import EngineEvent, Engine, RunKind, InterruptStatus, RunStatus
from agui_harness.errors import HarnessError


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
    await asyncio.sleep(0.05)
    interrupted = [event async for event in run_service.stream(first, "alice")]
    assert interrupted[-1].payload["outcome"]["type"] == "interrupt"

    second = await approval_service.start_resume("alice", resume_request(first, approved=True), "resume-hash")
    resumed = [event async for event in run_service.stream(second, "alice")]
    assert sum(event.type == "TOOL_CALL_START" for event in resumed) == 0
    assert sum(event.type == "TOOL_CALL_RESULT" for event in resumed) == 1
    assert resumed[-1].type == "RUN_FINISHED"
    assert fake_execution.resume_run_ids == [first.id]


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
    await asyncio.sleep(0.05)

    second = await approval_service.start_resume("alice", resume_request(first), "resume-hash")
    resumed = [event async for event in run_service.stream(second, "alice")]

    assert resumed[-1].type == "RUN_ERROR"
    failed = await store.get_run(second.id)
    assert failed.status == RunStatus.FAILED
    assert failed.error_code == "EXECUTION_UNKNOWN"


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
    await asyncio.sleep(0.05)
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
    from agui_harness.domain import Engine, RunKind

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
    await asyncio.sleep(0.05)

    # Now simulate a crash: invalidate the interrupts but leave the session in memory
    await store.invalidate_open_interrupts(first.thread_id)

    # Try to resume - it should fail with EXECUTION_UNKNOWN
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}

    with pytest.raises(HarnessError) as error:
        await approval_service.start_resume("alice", req, "resume-hash")
    assert error.value.code == "EXECUTION_UNKNOWN"


@pytest.mark.asyncio
async def test_approval_without_session_returns_execution_unknown(approval_service, store):
    from agui_harness.domain import Engine, RunKind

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
    await asyncio.sleep(0.05)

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
    await asyncio.sleep(0.05)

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
    await asyncio.sleep(0.05)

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
    await asyncio.sleep(0.1)  # Give more time for the event to process

    # Verify the interrupt was actually created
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
    await asyncio.sleep(0.05)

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
    await asyncio.sleep(0.05)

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
    await asyncio.sleep(0.05)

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
    for _ in range(100):
        if await store.open_interrupts(first.thread_id):
            break
        await asyncio.sleep(0.01)
    else:
        pytest.fail("initial approval was not persisted")

    # Resume
    req = {"threadId": first.thread_id, "runId": "resume-run", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}]}
    second = await approval_service.start_resume("alice", req, "resume-hash")
    await asyncio.sleep(0.05)

    # Check we have a new interrupt
    open_interrupts = await store.open_interrupts(first.thread_id)
    assert len(open_interrupts) == 1
    assert open_interrupts[0].id == "i2"

    # Check run status is INTERRUPTED
    run = await store.get_run(second.id)
    assert run.status == RunStatus.INTERRUPTED

    fake_execution.resume_events = [
        EngineEvent("tool_result", {"id": "tc2", "content": "approved"}),
        EngineEvent("completed"),
    ]
    req2 = {"threadId": first.thread_id, "runId": "resume-run-2", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i2", "status": "resolved", "payload": {"approved": True}}]}
    await approval_service.start_resume("alice", req2, "resume-hash-2")
    for _ in range(100):
        if len(fake_execution.resume_run_ids) >= 2:
            break
        await asyncio.sleep(0.01)
    assert fake_execution.resume_run_ids == [first.id, first.id]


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
    await asyncio.sleep(0.05)

    # Verify it's INTERRUPTED first
    run = await store.get_run(first.id)
    assert run.status == RunStatus.INTERRUPTED

    # Expire the interrupt
    expired = await approval_service.expire_due(datetime.now(timezone.utc))
    assert len(expired) == 1

    # Verify run is still INTERRUPTED
    run = await store.get_run(first.id)
    assert run.status == RunStatus.INTERRUPTED
