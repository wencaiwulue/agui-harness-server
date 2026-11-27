"""Session Runner FastAPI application."""
from __future__ import annotations

import hmac
import json
import os
from datetime import UTC
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from agui_harness.domain import Engine, StartRunCommand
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
    async def health() -> dict[str, str]:
        """Health check endpoint."""
        return {"status": "ok"}

    @app.post("/internal/runs", response_model=None)
    async def start(command: dict[str, Any]) -> StreamingResponse:
        """Start a run and stream NDJSON events."""
        async def events():
            async for event in service.start(StartRunCommand(**command)):
                yield json.dumps({"kind": event.kind, "payload": event.payload}, separators=(",", ":")) + "\n"

        return StreamingResponse(events(), media_type="application/x-ndjson")

    @app.post("/internal/runs/{run_id}/approvals", response_model=None)
    async def approvals(run_id: str, decisions: list[dict]) -> StreamingResponse | JSONResponse:
        """Resolve an approval and stream NDJSON events."""
        if run_id not in service.paused_runs:
            return JSONResponse({"error": "run is not paused"}, status_code=409)

        async def events():
            async for event in service.resolve(run_id, decisions):
                yield json.dumps({"kind": event.kind, "payload": event.payload}, separators=(",", ":")) + "\n"

        return StreamingResponse(events(), media_type="application/x-ndjson")

    @app.post("/internal/runs/{run_id}/cancel", response_model=None)
    async def cancel(run_id: str) -> JSONResponse:
        """Cancel a run."""
        await service.cancel(run_id)
        return JSONResponse({"status": "cancelled"}, status_code=200)

    return app


def _validate_env() -> None:
    """Validate required environment variables are present."""
    required = [
        "AH_THREAD_ID",
        "AH_USER_ID",
        "AH_ENGINE",
        "AH_WORKSPACE_PATH",
        "AH_HOME_PATH",
        "AH_PVC_NAME",
        "UPSTREAM_BASE_URL",
        "UPSTREAM_TOKEN",
        "RUNNER_TOKEN",
    ]
    missing = [var for var in required if var not in os.environ]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")


def _driver_for(spec):
    if spec.engine is Engine.CLAUDE_CODE:
        from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver
        return ClaudeCodeDriver(spec)
    if spec.engine is Engine.CODEX:
        from agui_harness.runner.drivers.codex import CodexDriver
        return CodexDriver(spec)
    raise ValueError("unsupported harness engine")


if __name__ == "__main__":
    """Production entrypoint - reconstruct spec from environment."""
    from datetime import datetime

    import uvicorn

    from agui_harness.domain import CredentialLease, SessionSpec

    _validate_env()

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
            datetime.max.replace(tzinfo=UTC),
        ),
    )

    driver = _driver_for(spec)

    uvicorn.run(
        create_runner_app(os.environ["RUNNER_TOKEN"], driver, spec),
        host="0.0.0.0",
        port=8080,
    )
