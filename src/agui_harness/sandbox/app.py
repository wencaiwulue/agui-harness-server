import hmac
import os
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from agui_harness.sandbox.service import SandboxService


def create_sandbox_app(token: str, workspace: Path, lease: str, generation: str) -> FastAPI:
    service = SandboxService(workspace)
    app = FastAPI()

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        if request.url.path != "/healthz":
            expected = f"Bearer {token}"
            if not hmac.compare_digest(request.headers.get("Authorization", ""), expected):
                return JSONResponse({"error": "unauthorized"}, status_code=401)
        return await call_next(request)

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/v1/tools/execute")
    async def execute(body: dict[str, Any]) -> JSONResponse:
        if body.get("lease") != lease or body.get("generation") != generation:
            return JSONResponse({"error": "workspace lease rejected"}, status_code=403)
        tool = body.get("tool")
        tool_input = body.get("input")
        key = body.get("idempotency_key")
        if not isinstance(tool, str) or not isinstance(tool_input, dict) or not isinstance(key, str):
            return JSONResponse({"error": "invalid tool request"}, status_code=400)
        result = await service.execute(tool, tool_input, key)
        return JSONResponse(result)

    @app.post("/v1/tools/cancel")
    async def cancel(body: dict[str, Any]) -> JSONResponse:
        if body.get("lease") != lease or body.get("generation") != generation:
            return JSONResponse({"error": "workspace lease rejected"}, status_code=403)
        key = body.get("idempotency_key")
        if not isinstance(key, str):
            return JSONResponse({"error": "invalid tool request"}, status_code=400)
        return JSONResponse({"cancelled": await service.cancel(key)})

    return app


def main() -> None:
    required = ("SANDBOX_TOKEN", "AH_WORKSPACE_LEASE", "AH_FENCING_GENERATION")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")
    uvicorn.run(
        create_sandbox_app(
            token=os.environ["SANDBOX_TOKEN"],
            workspace=Path(os.environ.get("AH_WORKSPACE_PATH", "/workspaces/default")),
            lease=os.environ["AH_WORKSPACE_LEASE"],
            generation=os.environ["AH_FENCING_GENERATION"],
        ),
        host="0.0.0.0",
        port=8080,
    )


if __name__ == "__main__":
    main()
