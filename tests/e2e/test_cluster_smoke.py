from concurrent.futures import ThreadPoolExecutor

import httpx


def event_types(events):
    return [event["type"] for event in events]


def test_cluster_sandbox_has_no_model_credentials(cluster):
    for engine in ["claude_code"]:
        events = cluster.run_prompt(engine, "approval")
        interrupt = next(item for event in events for item in event.get("outcome", {}).get("interrupts", []))
        with ThreadPoolExecutor(max_workers=1) as pool:
            resumed_future = pool.submit(cluster.resume, engine, interrupt)
            pod = cluster.wait_for_sandbox()
            assert not resumed_future.done()
            assert pod["spec"]["runtimeClassName"] == "gvisor"
            environment = cluster.pod_environment(pod)
            assert environment.get("DEEPSEEK_API_KEY") is None
            assert environment.get("UPSTREAM_TOKEN") is None
            assert environment.get("ANTHROPIC_AUTH_TOKEN") is None
            assert cluster.network_policy_allows_only(pod, ["agui-harness-worker"])
            resumed = resumed_future.result(timeout=30)
        assert event_types(resumed)[-1] == "RUN_FINISHED"


def test_codex_engine_is_not_available(cluster):
    response = httpx.post(
        f"{cluster.base_url}/v1/agui/runs",
        headers={"X-User-ID": "e2e"},
        json={
            "threadId": "codex-unsupported",
            "runId": "codex-unsupported-run",
            "messages": [{"id": "m1", "role": "user", "content": "hello"}],
            "forwardedProps": {"engine": "codex", "workspace": "default"},
        },
        timeout=30,
    )
    assert response.status_code == 400
    assert response.json()["code"] == "INVALID_ENGINE"
