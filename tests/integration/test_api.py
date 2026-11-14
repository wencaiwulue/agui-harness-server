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
