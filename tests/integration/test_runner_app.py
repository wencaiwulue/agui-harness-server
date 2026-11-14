from fastapi.testclient import TestClient
from agui_harness.runner.app import create_runner_app
from tests.factories import run_command, fake_driver


def test_runner_requires_token_and_streams_ndjson():
    app = create_runner_app(token="runner-secret", driver=fake_driver())
    client = TestClient(app)
    assert client.post("/internal/runs", json=run_command()).status_code == 401
    response = client.post("/internal/runs", json=run_command(), headers={"Authorization": "Bearer runner-secret"})
    assert response.status_code == 200
    assert '"kind":"text_delta"' in response.text
    assert '"kind":"completed"' in response.text
