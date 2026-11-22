import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from agui_harness.errors import HarnessError


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Migrate database schema first, then reconcile and start tasks
    if app.state.runs and hasattr(app.state.runs, 'store'):
        await app.state.runs.store.migrate()

    if app.state.recovery:
        # Skip reconcile in always-on mode (Temporal handles recovery)
        if not app.state.settings.always_on_enabled:
            await app.state.recovery.reconcile()
        await app.state.recovery.start_background_tasks()

    # Connect Temporal client if always-on enabled and not already injected
    owned_temporal_client = None
    if app.state.settings.always_on_enabled and (not hasattr(app.state, 'temporal_client') or app.state.temporal_client is None):
        from agui_harness.temporal.client import connect_client
        owned_temporal_client = await connect_client(app.state.settings)
        app.state.temporal_client = owned_temporal_client

    yield

    # Shutdown: Stop background tasks
    if app.state.recovery:
        await app.state.recovery.stop_background_tasks()

    # Close Temporal client only if we own it (not injected)
    if owned_temporal_client is not None:
        await owned_temporal_client.close()


def create_app(
    runs=None,
    approvals=None,
    recovery=None,
    webhook_sources=None,
    temporal_client: Any = None
) -> FastAPI:
    from agui_harness.config import Settings
    settings: Settings
    if runs is None:
        # Production mode - build services from settings
        from agui_harness.core.bootstrap import build_services
        settings = Settings()
        runs, approvals, recovery = build_services(settings)
    else:
        # Get settings from the runs service if available
        maybe_settings = getattr(runs, 'settings', None)
        if maybe_settings is None:
            settings = Settings()
        else:
            settings = maybe_settings

    app = FastAPI(lifespan=lifespan)
    app.state.runs = runs
    app.state.approvals = approvals
    app.state.recovery = recovery
    app.state.settings = settings

    # Set up webhook sources
    if webhook_sources is not None:
        # Use explicit injection for tests
        app.state.webhook_sources = webhook_sources
    else:
        # Production mode: use settings
        app.state.webhook_sources = settings.webhook_sources

    # Set up inbox store if store is available
    if runs and hasattr(runs, 'store'):
        from agui_harness.store.inbox import InboxStore
        app.state.inbox = InboxStore(runs.store)

    # Set up injected Temporal client if provided
    if temporal_client is not None:
        app.state.temporal_client = temporal_client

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

    # Include followups, schedules, and webhooks routers only if always-on is enabled
    if settings.always_on_enabled:
        from agui_harness.api.followups import router as followups_router
        from agui_harness.api.schedules import router as schedules_router
        from agui_harness.api.webhooks import router as webhooks_router
        app.include_router(followups_router)
        app.include_router(schedules_router)
        app.include_router(webhooks_router)

    return app
