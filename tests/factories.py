from agui_harness.domain import ApprovalDecision, EngineEvent, StartRunCommand


def normal_request():
    return {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hello"}], "forwardedProps": {"engine": "claude_code", "workspace": "default"}}


def approval_request():
    return {"threadId": "approval-thread", "runId": "approval-run", "messages": [{"id": "m1", "role": "user", "content": "write a file"}], "forwardedProps": {"engine": "claude_code", "workspace": "default"}}


def resume_request(first, approved=True):
    return {"threadId": first.thread_id, "runId": f"{first.id}-resume", "messages": [], "forwardedProps": {}, "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": approved}}]}


def partial_resume():
    return {"threadId": "approval-thread", "runId": "partial-resume", "messages": [], "forwardedProps": {}, "resume": []}


def allow(approval):
    return ApprovalDecision(interrupt_id=approval.payload["interrupt_id"], status="resolved", approved=True)


def start_command():
    return StartRunCommand(run_id="r1", prompt="hello")


def credential_scope():
    return {"key_name": "ah-run-1", "models": ["claude-default"], "rpm_limit": 2, "max_budget": 0.1, "max_parallel_requests": 1, "duration": "15m", "user_id": "alice"}


def run_payload():
    return normal_request()


def run_command():
    return {"run_id": "r1", "prompt": "hello", "native_session_ref": None}


def fake_driver():
    from agui_harness.runner.drivers.fake import FakeDriver
    return FakeDriver([EngineEvent("text_delta", {"text": "hello"}), EngineEvent("completed")])


def post_run(client, user_id, thread_id, run_id):
    payload = normal_request() | {"threadId": thread_id, "runId": run_id}
    return client.post("/v1/agui/runs", headers={"X-User-ID": user_id}, json=payload)


def disconnect_after(response, marker):
    assert marker in response.text
    return response


def get_events(client, user_id, thread_id, after=0):
    return client.get(f"/v1/threads/{thread_id}/events/stream", headers={"X-User-ID": user_id, "Last-Event-ID": str(after)})


def event_sequences(response):
    return [int(line[4:]) for line in response.text.splitlines() if line.startswith("id: ")]


def event_types(events):
    return [event.type if hasattr(event, "type") else event["type"] for event in events]
