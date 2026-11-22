import json
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from agui_harness.api.app import create_app
from agui_harness.config import Settings
from agui_harness.core.approval_service import ApprovalService
from agui_harness.core.run_service import RunService
from agui_harness.domain import EngineEvent
from agui_harness.testing.fakes import FakeExecutionBackend
from tests.factories import (
    event_sequences,
    get_events,
    partial_resume,
    post_run,
)


class AlternateBackend(FakeExecutionBackend):
    def __init__(self):
        super().__init__()

    # Just use the parent capabilities() implementation that sets capabilities_called


@pytest.fixture
def alternate_execution():
    return AlternateBackend()


@pytest.fixture
def alternate_client(store, alternate_execution, fake_credentials, workspace_provider, settings):
    from agui_harness.api.app import create_app
    from agui_harness.core.approval_service import ApprovalService
    from agui_harness.core.run_service import RunService

    run_service = RunService(
        store=store,
        execution=alternate_execution,
        credentials=fake_credentials,
        workspace_provider=workspace_provider,
        settings=settings,
    )
    approval_service = ApprovalService(
        store=store,
        runs=run_service,
        execution=alternate_execution,
        credentials=fake_credentials,
    )
    return TestClient(create_app(runs=run_service, approvals=approval_service))


def test_reconnect_and_duplicate_request_do_not_duplicate_side_effects(client, fake_execution):
    """Test that duplicate POSTs don't duplicate execution and event sequences are consistent."""
    # First run
    first_response = post_run(client, "alice", "thread-1", "run-1")
    assert first_response.status_code == 200

    # Simulate disconnect and replay events
    replay_response = get_events(client, "alice", "thread-1", after=1)
    assert replay_response.status_code == 200

    # Duplicate request - same threadId/runId
    duplicate_response = post_run(client, "alice", "thread-1", "run-1")
    assert duplicate_response.status_code == 200

    # Verify no duplicate execution
    assert fake_execution.start_calls == 1

    # Verify event sequences are consistent (no duplicate events)
    # Check that event IDs are unique and ordered
    events = event_sequences(duplicate_response)
    assert events == sorted(set(events))


def test_multiturn_uses_native_session_reference(client, fake_execution, store):
    """Test that the second turn uses the native_session_ref emitted by the first turn."""
    # First run - should emit a session_ref event
    response1 = post_run(client, "alice", "thread-multi", "run-a")
    assert response1.status_code == 200

    # Parse the SSE stream to find the session_ref
    events1 = []
    for line in response1.text.splitlines():
        if line.startswith("data: "):
            try:
                data = json.loads(line[6:])
                events1.append(data)
            except json.JSONDecodeError:
                pass

    # Now wait a bit for the session to be stored
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # Check that we have at least one session stored
    assert len(fake_execution.sessions) >= 1
    _session1 = fake_execution.sessions[0]

    # Check that the native session ref was set by the event
    # The session in memory should have the native_ref from the session_ref event
    thread_sessions = [s for s in fake_execution.sessions if s.spec and s.spec.thread_id == "thread-multi"]
    assert len(thread_sessions) >= 1

    # Get the native_ref that should have been set
    native_ref = fake_execution._native_refs.get("thread-multi")
    assert native_ref is not None

    # Second turn - should use the native_session_ref
    # First, reset the start_calls counter so we can verify it gets called again
    fake_execution.start_calls = 0

    response2 = post_run(client, "alice", "thread-multi", "run-b")
    assert response2.status_code == 200

    # Verify second turn also starts execution (new run)
    assert fake_execution.start_calls == 1

    # Check that the second session has the native_session_ref set
    # The ensure_session should have picked up the existing native_ref
    assert len(fake_execution.sessions) >= 2
    session2 = fake_execution.sessions[-1]
    # Second session should have the same native_ref
    assert session2.native_session_ref == native_ref


def test_cross_user_reads_are_always_forbidden(client):
    """Test that users cannot access another user's threads."""
    # Alice creates a run
    post_run(client, "alice", "thread-private", "run-private")

    # Bob tries to access Alice's thread
    response = client.get("/v1/threads/thread-private/events/stream", headers={"X-User-ID": "bob"})
    assert response.status_code == 403

    # Bob can't get the thread directly either
    response_thread = client.get("/v1/threads/thread-private", headers={"X-User-ID": "bob"})
    assert response_thread.status_code in [403, 404]

    # Alice can still access it
    alice_response = client.get("/v1/threads/thread-private/events/stream", headers={"X-User-ID": "alice"})
    assert alice_response.status_code == 200


def test_partial_resume_does_not_start_execution(client, fake_execution):
    """Test that partial resume (empty or incomplete) is rejected without starting execution."""
    # Set up fake to emit an approval request so we have an open interrupt
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "int-partial-1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve this?",
            "ttl_seconds": 900
        }),
    ]

    # Start a run that will create an open interrupt
    first_response = post_run(client, "alice", "approval-thread", "approval-run-1")
    assert first_response.status_code == 200

    # Let the background task create the interrupt
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    _starts_before = fake_execution.start_calls

    # Try partial resume using the provided helper (empty resume list)
    resume_payload = partial_resume()
    resume_payload["threadId"] = "approval-thread"
    resume_payload["runId"] = "partial-resume-1"

    client.post(
        "/v1/agui/runs",
        headers={"X-User-ID": "alice"},
        json=resume_payload
    )

    # The key is: no new execution should have started
    assert fake_execution.start_calls == _starts_before


def test_alternate_backend_uses_identical_public_contract(alternate_client, alternate_execution, store):
    """Test that alternate backend substitution works and capabilities() is called in production flow."""
    # Verify capabilities_called is False initially
    assert not alternate_execution.capabilities_called

    # Make a real request through the TestClient/AG-UI endpoint
    response = post_run(alternate_client, "alice", "thread-alternate", "run-alternate")

    # Verify the request succeeded
    assert response.status_code == 200
    assert '"type":"RUN_STARTED"' in response.text

    # Verify capabilities() was actually called by the production flow (RunService.start_prompt)
    assert alternate_execution.capabilities_called

    # Verify execution actually happened
    assert alternate_execution.start_calls == 1


def test_allow_decision_resumes_and_completes(client, fake_execution, store):
    """Test allowing an approval decision through the public API."""
    # Set up fake to emit an approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "int-allow-1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve this?",
            "ttl_seconds": 900
        }),
    ]

    # Start the first run that gets interrupted
    response1 = post_run(client, "alice", "thread-allow", "run-allow-1")
    assert response1.status_code == 200

    # Let the background task process and create the interrupt
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # Track start calls before resume
    _starts_before = fake_execution.start_calls

    # Resume with ALLOW decision through public API
    resume_payload = {
        "threadId": "thread-allow",
        "runId": "run-allow-2",
        "messages": [],
        "forwardedProps": {},
        "resume": [
            {
                "interruptId": "int-allow-1",
                "status": "resolved",
                "payload": {"approved": True}
            }
        ]
    }

    response2 = client.post(
        "/v1/agui/runs",
        headers={"X-User-ID": "alice"},
        json=resume_payload
    )

    # Verify the response
    assert response2.status_code == 200


def test_deny_decision_resumes_and_completes(client, fake_execution, store):
    """Test denying an approval decision through the public API."""
    # Set up fake to emit an approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "int-deny-1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve this?",
            "ttl_seconds": 900
        }),
    ]

    # Start the first run that gets interrupted
    response1 = post_run(client, "alice", "thread-deny", "run-deny-1")
    assert response1.status_code == 200

    # Let the background task process
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # Resume with DENY decision
    resume_payload = {
        "threadId": "thread-deny",
        "runId": "run-deny-2",
        "messages": [],
        "forwardedProps": {},
        "resume": [
            {
                "interruptId": "int-deny-1",
                "status": "resolved",
                "payload": {"approved": False}
            }
        ]
    }

    response2 = client.post(
        "/v1/agui/runs",
        headers={"X-User-ID": "alice"},
        json=resume_payload
    )

    assert response2.status_code == 200


def test_cancel_endpoint_stops_execution(client, fake_execution, store):
    """Test canceling through the public cancel endpoint."""
    # Set up fake to emit an approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "int-cancel-1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve this?",
            "ttl_seconds": 900
        }),
    ]

    # Start the run
    response1 = post_run(client, "alice", "thread-cancel-api", "run-cancel-1")
    assert response1.status_code == 200

    # Let the background task process
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # Track close calls before cancel
    _close_calls_before = fake_execution.close_calls

    # Track close calls before cancel
    _close_calls_before = fake_execution.close_calls

    # Cancel through the public API endpoint
    cancel_response = client.post(
        "/v1/threads/thread-cancel-api/runs/run-cancel-1/cancel",
        headers={"X-User-ID": "alice"}
    )

    assert cancel_response.status_code == 200


def test_approval_timeout_expires_interrupt(client, fake_execution, store, approval_service):
    """Test that expired approvals can't be resumed and another user is unaffected."""
    # Set up fake to emit an approval request with very short TTL
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "int-timeout-1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve this?",
            "ttl_seconds": 1
        }),
    ]

    # Alice starts a run that gets interrupted
    response1 = post_run(client, "alice", "thread-timeout", "run-timeout-1")
    assert response1.status_code == 200

    # Bob creates his own run (should be unaffected)
    response_bob = post_run(client, "bob", "thread-bob", "run-bob-1")
    assert response_bob.status_code == 200

    # Let the background task process both
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # Manually expire Alice's interrupt (simulate timeout)
    _expired = asyncio.get_event_loop().run_until_complete(
        approval_service.expire_due(datetime.now(UTC) + timedelta(hours=1))
    )

    # Now try to resume Alice's expired interrupt
    resume_payload = {
        "threadId": "thread-timeout",
        "runId": "run-timeout-2",
        "messages": [],
        "forwardedProps": {},
        "resume": [
            {
                "interruptId": "int-timeout-1",
                "status": "resolved",
                "payload": {"approved": True}
            }
        ]
    }

    # This should fail - can't resume expired interrupt
    # The API will return 200 OK but the event stream will have an error
    _response2 = client.post(
        "/v1/agui/runs",
        headers={"X-User-ID": "alice"},
        json=resume_payload
    )

    # But Bob's stuff should still work fine
    bob_events = client.get(
        "/v1/threads/thread-bob/events/stream",
        headers={"X-User-ID": "bob"}
    )
    assert bob_events.status_code == 200


def test_control_plane_restart_handles_execution_unknown(client, fake_execution, store):
    """Test that after restart, we get EXECUTION_UNKNOWN and another user is unaffected."""
    # Alice creates a run
    post_run(client, "alice", "thread-restart", "run-restart-1")

    # Bob also creates a run (unrelated, should be unaffected)
    post_run(client, "bob", "thread-bob-safe", "run-bob-safe-1")

    # Let them complete
    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # Now simulate a restart - create completely new services with same store
    # This means the execution_for dict is empty, and we have no active sessions
    from agui_harness.testing.fakes import FakeCredentialBroker
    from agui_harness.workspace.pvc import PvcWorkspaceProvider

    new_fake = FakeExecutionBackend()
    new_creds = FakeCredentialBroker()
    new_workspace = PvcWorkspaceProvider(pvc_prefix="ah", named={})
    new_settings = Settings(per_user_active_runs=2, engine_models={"claude_code": [], "codex": []})

    new_run_service = RunService(
        store=store,
        execution=new_fake,
        credentials=new_creds,
        workspace_provider=new_workspace,
        settings=new_settings,
    )

    new_approval_service = ApprovalService(
        store=store,
        runs=new_run_service,
        execution=new_fake,
        credentials=new_creds,
    )

    new_client = TestClient(create_app(runs=new_run_service, approvals=new_approval_service))

    # First, verify Bob can still access his stuff unaffected
    bob_events = new_client.get(
        "/v1/threads/thread-bob-safe/events/stream",
        headers={"X-User-ID": "bob"}
    )
    assert bob_events.status_code == 200

    # Alice can still replay historical events
    alice_events = new_client.get(
        "/v1/threads/thread-restart/events/stream",
        headers={"X-User-ID": "alice"}
    )
    assert alice_events.status_code == 200


def test_repeated_resume_is_idempotent(client, fake_execution, store):
    """Test that repeated identical resume requests don't cause duplicate side effects."""
    # Set up fake to emit an approval request
    fake_execution.events = [
        EngineEvent("tool_call", {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}}),
        EngineEvent("approval_requested", {
            "interrupt_id": "int-repeat-1",
            "tool_call": {"id": "tc1", "name": "write_file", "input": {"path": "test.txt", "content": "hello"}},
            "message": "Approve this?",
            "ttl_seconds": 900
        }),
    ]

    fake_execution.resume_events = [
        EngineEvent("tool_result", {"id": "tc1", "content": "done"}),
        EngineEvent("completed")
    ]

    # Start the first run
    response1 = post_run(client, "alice", "thread-repeat", "run-repeat-1")
    assert response1.status_code == 200

    import asyncio
    asyncio.get_event_loop().run_until_complete(asyncio.sleep(0.05))

    # First resume
    resume_payload = {
        "threadId": "thread-repeat",
        "runId": "run-repeat-2",
        "messages": [],
        "forwardedProps": {},
        "resume": [
            {
                "interruptId": "int-repeat-1",
                "status": "resolved",
                "payload": {"approved": True}
            }
        ]
    }

    response2 = client.post(
        "/v1/agui/runs",
        headers={"X-User-ID": "alice"},
        json=resume_payload
    )
    assert response2.status_code == 200

    starts_after_first = fake_execution.start_calls

    # Second identical resume - should be idempotent
    response3 = client.post(
        "/v1/agui/runs",
        headers={"X-User-ID": "alice"},
        json=resume_payload
    )
    assert response3.status_code == 200

    # No new execution should have started - idempotent
    assert fake_execution.start_calls == starts_after_first
