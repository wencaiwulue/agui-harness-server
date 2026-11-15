def event_types(events):
    return [event["type"] for event in events]

def test_cluster_runner_has_no_real_upstream_key(cluster):
    for engine in ["claude_code", "codex"]:
        events = cluster.run_prompt(engine, "approval")
        interrupt = next(item for event in events for item in event.get("outcome", {}).get("interrupts", []))
        pod = cluster.wait_for_runner()
        assert pod["spec"]["runtimeClassName"] == "gvisor"
        assert cluster.pod_environment(pod).get("DEEPSEEK_API_KEY") is None
        assert cluster.network_policy_allows_only(pod, ["agui-harness-control", "litellm"])
        resumed = cluster.resume(engine, interrupt)
        assert event_types(resumed)[-1] == "RUN_FINISHED"
