"""Session Runner FastAPI application."""
from __future__ import annotations
import hmac
import json
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse, JSONResponse
from agui_harness.domain import StartRunCommand
from agui_harness.runner.service import RunnerService


def create_runner_app(token: str, driver, spec=None) -> FastAPI:
    """Create the runner FastAPI application."""
    app = FastAPI()
    service = RunnerService(driver, spec)

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        """Authenticate requests using constant-time comparison."""
        if request.url.path != "/healthz":
            auth_header = request.headers.get("Authorization", "")
            expected = f"Bearer {token}"
            if not hmac.compare_digest(auth_header, expected):
                return JSONResponse({"error": "unauthorized"}, status_code=401)
        return await call_next(request)

    @app.get("/healthz")
    async def health():
        """Health check endpoint."""
        return {"status": "ok"}

    @app.post("/internal/runs")
    async def start(command: dict):
        """Start a run and stream NDJSON events."""
        async def events():
            async for event in service.start(StartRunCommand(**command)):
                yield json.dumps({"kind": event.kind, "payload": event.payload}, separators=(",", ":")) + "\n"

        return StreamingResponse(events(), media_type="application/x-ndjson")

    @app.post("/internal/runs/{run_id}/approvals")
    async def approvals(run_id: str, decisions: list[dict]):
        """Resolve an approval and stream NDJSON events."""
        async def events():
            async for event in service.resolve(run_id, decisions):
                yield json.dumps({"kind": event.kind, "payload": event.payload}, separators=(",", ":")) + "\n"

        return StreamingResponse(events(), media_type="application/x-ndjson")

    return app


if __name__ == "__main__":
    """Production entrypoint - reconstruct spec from environment."""
    import os
    import uvicorn
    from datetime import datetime, timezone
    from agui_harness.domain import CredentialLease, Engine, SessionSpec

    spec = SessionSpec(
        thread_id=os.environ["AH_THREAD_ID"],
        user_id=os.environ["AH_USER_ID"],
        engine=Engine(os.environ["AH_ENGINE"]),
        workspace_path=os.environ["AH_WORKSPACE_PATH"],
        home_path=os.environ["AH_HOME_PATH"],
        pvc_name=os.environ["AH_PVC_NAME"],
        model=os.environ.get("AH_MODEL") or None,
        lease=CredentialLease(
            "pod-scoped",
            os.environ["UPSTREAM_BASE_URL"],
            os.environ["UPSTREAM_TOKEN"],
            datetime.max.replace(tzinfo=timezone.utc),
        ),
    )

    # Note: Real drivers would be imported here
    # For now, use a placeholder
    from agui_harness.runner.drivers.fake import FakeDriver
    from agui_harness.domain import EngineEvent
    driver = FakeDriver([EngineEvent("text_delta", {"text": "placeholder"}), EngineEvent("completed")])

    uvicorn.run(
        create_runner_app(os.environ["RUNNER_TOKEN"], driver, spec),
        host="0.0.0.0",
        port=8080,
    )
