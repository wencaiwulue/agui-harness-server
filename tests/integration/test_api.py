from fastapi.testclient import TestClient
from tests.factories import post_run, run_payload, get_events, event_types


def test_cross_user_thread_is_forbidden(client):
    post_run(client, "alice", "thread-owned-by-alice", "run-owned")
    response = client.get("/v1/threads/thread-owned-by-alice", headers={"X-User-ID": "bob"})
    assert response.status_code == 403


def test_run_stream(client):
    response = client.post("/v1/agui/runs", headers={"X-User-ID": "alice"}, json=run_payload())
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert '"type":"RUN_STARTED"' in response.text
    assert '"type":"RUN_FINISHED"' in response.text


def test_healthz_endpoint(client):
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}


def test_readyz_endpoint(client):
    response = client.get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_forwarded_props_rejects_unknown_keys(client):
    payload = run_payload()
    payload["forwardedProps"]["unknown_key"] = "value"
    response = client.post("/v1/agui/runs", headers={"X-User-ID": "alice"}, json=payload)
    assert response.status_code == 422


def test_cancellation_endpoint(client):
    # First create a run
    post_run(client, "alice", "thread-cancel", "run-cancel")

    # Cancel it
    response = client.post(
        "/v1/threads/thread-cancel/runs/run-cancel/cancel",
        headers={"X-User-ID": "alice"}
    )
    assert response.status_code == 200


def test_cancellation_requires_ownership(client):
    # Create run as alice
    post_run(client, "alice", "thread-owned-cancel", "run-owned-cancel")

    # Try to cancel as bob
    response = client.post(
        "/v1/threads/thread-owned-cancel/runs/run-owned-cancel/cancel",
        headers={"X-User-ID": "bob"}
    )
    assert response.status_code == 403


def test_event_replay_endpoint(client):
    # First create a run to generate events
    post_run(client, "alice", "thread-replay", "run-replay")

    # Replay events
    response = client.get(
        "/v1/threads/thread-replay/events/stream",
        headers={"X-User-ID": "alice"}
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
