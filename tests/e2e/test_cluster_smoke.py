from concurrent.futures import ThreadPoolExecutor


def event_types(events):
    return [event["type"] for event in events]


def test_cluster_sandbox_has_no_model_credentials(cluster):
    for engine in ["claude_code", "codex"]:
        events = cluster.run_prompt(engine, "approval")
        interrupt = next(
            item
            for event in events
            for item in event.get("outcome", {}).get("interrupts", [])
        )

        # Approval recovery must not depend on the original Worker process.
        cluster.restart_worker()
        with ThreadPoolExecutor(max_workers=1) as pool:
            resumed_future = pool.submit(cluster.resume, engine, interrupt)
            pod = cluster.wait_for_sandbox()
            assert not resumed_future.done()
            assert pod["spec"]["runtimeClassName"] == "gvisor"
            assert pod["spec"]["automountServiceAccountToken"] is False
            environment = cluster.pod_environment(pod)
            assert environment.get("DEEPSEEK_API_KEY") is None
            assert environment.get("UPSTREAM_TOKEN") is None
            assert environment.get("ANTHROPIC_AUTH_TOKEN") is None
            assert environment.get("OPENAI_API_KEY") is None
            assert cluster.network_policy_allows_only(pod, ["agui-harness-worker"])
            resumed = resumed_future.result(timeout=60)
        assert event_types(resumed)[-1] == "RUN_FINISHED"
