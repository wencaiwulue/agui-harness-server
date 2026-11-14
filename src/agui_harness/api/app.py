import uuid
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from agui_harness.errors import HarnessError


def create_app(runs=None, approvals=None, recovery=None) -> FastAPI:
    if runs is None:
        # Production mode - build services from settings
        from agui_harness.config import Settings
        # Note: bootstrap.build_services doesn't exist yet, we'll just use the injected mode for now
        # For now, require injection in all cases
        raise NotImplementedError("Production mode requires bootstrap.build_services")

    app = FastAPI()
    app.state.runs = runs
    app.state.approvals = approvals
    app.state.recovery = recovery

    @app.exception_handler(HarnessError)
    async def harness_error_handler(request: Request, exc: HarnessError):
        return JSONResponse(
            status_code=exc.http_status,
            content={"code": exc.code, "message": exc.message}
        )

    @app.exception_handler(Exception)
    async def general_error_handler(request: Request, exc: Exception):
        correlation_id = str(uuid.uuid4())
        return JSONResponse(
            status_code=500,
            content={"code": "INTERNAL_ERROR", "message": f"An internal error occurred. Correlation ID: {correlation_id}"}
        )

    from agui_harness.api.routes import router
    app.include_router(router)

    return app
