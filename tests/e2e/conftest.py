import json
import os
import subprocess
import time
import uuid

import pytest


def kubectl_cmd():
    cmd = ["kubectl"]
    if "KUBECONFIG" in os.environ:
        cmd.extend(["--kubeconfig", os.environ["KUBECONFIG"]])
    if "NAMESPACE" in os.environ:
        cmd.extend(["-n", os.environ["NAMESPACE"]])
    return cmd

class KindCluster:
    def __init__(self):
        self.base_url = os.environ["AH_TEST_BASE_URL"]
        self.namespace = os.environ.get("NAMESPACE", "agui-harness-e2e")
        self.test_id = uuid.uuid4().hex[:12]

    def thread_id(self, engine):
        return f"e2e-{engine}-{self.test_id}"

    def run_id(self, engine, number):
        return f"e2e-{engine}-run-{number}-{self.test_id}"

    def wait_for_sandbox(self):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            output = subprocess.check_output(kubectl_cmd() + ["get", "pods", "-l", "app=agui-harness-sandbox", "-o", "json", "-n", self.namespace])
            pods = json.loads(output)["items"]
            if pods:
                return pods[0]
            time.sleep(0.2)
        raise AssertionError("no Sandbox Pod found")

    def restart_worker(self):
        deployment = os.environ.get("AH_TEST_WORKER_DEPLOYMENT", "agui-harness-worker")
        command = kubectl_cmd() + ["-n", self.namespace]
        subprocess.check_call(command + ["rollout", "restart", f"deployment/{deployment}"])
        subprocess.check_call(command + [
            "rollout", "status", f"deployment/{deployment}", "--timeout=60s",
        ])

    def pod_environment(self, pod):
        return {item["name"]: item.get("value") for item in pod["spec"]["containers"][0].get("env", [])}

    def network_policy_allows_only(self, pod, allowed):
        output = subprocess.check_output(kubectl_cmd() + ["get", "networkpolicy", "-o", "json", "-n", self.namespace])
        policies = json.loads(output)["items"]
        assert policies
        for policy in policies:
            selector = policy["spec"].get("podSelector", {}).get("matchLabels", {})
            if any(pod["metadata"]["labels"].get(key) != value for key, value in selector.items()):
                continue
            for rule in policy["spec"].get("ingress", []):
                for peer in rule.get("from", []):
                    if "ipBlock" in peer:
                        continue
                    app = peer.get("podSelector", {}).get("matchLabels", {}).get("app")
                    assert app in allowed, f"unexpected ingress peer: {peer}"
            for rule in policy["spec"].get("egress", []):
                if any(port.get("port") == 53 for port in rule.get("ports", [])):
                    continue
                for peer in rule.get("to", []):
                    if "ipBlock" in peer:
                        continue
                    app = peer.get("podSelector", {}).get("matchLabels", {}).get("app")
                    assert app in allowed, f"unexpected egress peer: {peer}"
        return True

    def run_prompt(self, engine, prompt):
        import httpx
        payload = {"threadId": self.thread_id(engine), "runId": self.run_id(engine, 1), "messages": [{"id": "m1", "role": "user", "content": prompt}], "forwardedProps": {"engine": engine, "workspace": "default"}}
        response = httpx.post(f"{self.base_url}/v1/agui/runs", headers={"X-User-ID": "e2e"}, json=payload, timeout=120)
        response.raise_for_status()
        return [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]

    def resume(self, engine, interrupt):
        import httpx
        payload = {"threadId": self.thread_id(engine), "runId": self.run_id(engine, 2), "messages": [], "forwardedProps": {}, "resume": [{"interruptId": interrupt["id"], "status": "resolved", "payload": {"approved": True}}]}
        response = httpx.post(f"{self.base_url}/v1/agui/runs", headers={"X-User-ID": "e2e"}, json=payload, timeout=120)
        response.raise_for_status()
        return [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]

@pytest.fixture
def cluster():
    return KindCluster()
