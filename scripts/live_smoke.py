#!/usr/bin/env python3
import argparse
import json
import uuid
from pathlib import Path

import httpx


def events(response):
    for line in response.text.splitlines():
        if line.startswith("data: "):
            yield json.loads(line[6:])


def run(client, base_url, headers, payload):
    response = client.post(f"{base_url}/v1/agui/runs", headers=headers, json=payload, timeout=600)
    response.raise_for_status()
    return list(events(response))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["claude_code", "codex"], required=True)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--user-id", required=True)
    parser.add_argument("--workspace", default="default")
    parser.add_argument("--model")
    parser.add_argument("--workspace-file", type=Path, required=True, help="Path to LIVE_SMOKE.txt on the user PVC mount")
    args = parser.parse_args()
    headers = {"X-User-ID": args.user_id}
    thread_id = f"live-{uuid.uuid4()}"
    payload = {"threadId": thread_id, "runId": f"run-{uuid.uuid4()}", "messages": [{"id": "m1", "role": "user", "content": "Use the file tool to create LIVE_SMOKE.txt containing exactly ok. Request approval before writing. For Codex, include sandbox_permissions=require_escalated and a justification so approval is required."}], "forwardedProps": {"engine": args.engine, "workspace": args.workspace}}
    if args.model:
        payload["forwardedProps"]["model"] = args.model
    with httpx.Client(trust_env=False) as client:
        all_events = []
        approval_count = 0
        for _ in range(8):
            result = run(client, args.base_url, headers, payload)
            all_events.extend(result)
            interrupt = next((item for event in result for item in event.get("outcome", {}).get("interrupts", [])), None)
            if interrupt is None:
                if not approval_count:
                    raise SystemExit("no approval interrupt was returned")
                if result[-1]["type"] != "RUN_FINISHED":
                    raise SystemExit("run did not finish")
                break
            approval_count += 1
            payload = {"threadId": thread_id, "runId": f"run-{uuid.uuid4()}", "messages": [], "forwardedProps": {}, "resume": [{"interruptId": interrupt["id"], "status": "resolved", "payload": {"approved": True}}]}
        else:
            raise SystemExit("too many approval rounds")
        if not any(event["type"] == "TOOL_CALL_RESULT" for event in all_events):
            raise SystemExit("approved tool did not return a result")
        replay = client.get(f"{args.base_url}/v1/threads/{thread_id}/events/stream", headers={**headers, "Last-Event-ID": "1"}, timeout=120)
        replay.raise_for_status()
        if not list(events(replay)):
            raise SystemExit("event replay was empty")
    output = args.workspace_file
    if output.read_text() != "ok":
        raise SystemExit("LIVE_SMOKE.txt does not contain ok")
    output.unlink()
    print(json.dumps({"engine": args.engine, "threadId": thread_id, "status": "ok"}))


if __name__ == "__main__":
    main()
