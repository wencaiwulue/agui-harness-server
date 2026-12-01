import json
import re
from typing import Any

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from agui_harness.store.webhook_sources import WebhookSource


def _validate_webhook_source(source: Any) -> WebhookSource:
    if not isinstance(source, dict):
        raise TypeError("Each webhook source must be an object")

    required_fields = ["token_hash", "user_id", "thread_id"]
    for field in required_fields:
        if field not in source:
            raise ValueError(f"Missing required field '{field}' in webhook source")

    token_hash = source["token_hash"]
    if not isinstance(token_hash, str):
        raise TypeError("token_hash must be a string")
    if len(token_hash) != 64:
        raise ValueError("token_hash must be 64 hex characters long")
    if not re.fullmatch(r"^[0-9a-fA-F]+$", token_hash):
        raise ValueError("token_hash must contain only hexadecimal characters")

    return WebhookSource(
        token_hash=token_hash,
        user_id=str(source["user_id"]),
        thread_id=str(source["thread_id"])
    )

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AH_", extra="ignore")
    database_url: str = "sqlite+aiosqlite:///./harness.db"
    user_header: str = "X-User-ID"
    approval_ttl_seconds: int = 900
    run_timeout_seconds: int = 3600
    sse_heartbeat_seconds: int = 15
    per_user_active_runs: int = 2
    default_workspace: str = "default"
    runner_image: str = "agui-harness-runner:local"
    sandbox_image: str = "agui-harness-sandbox:local"
    k8s_namespace: str = "default"
    runtime_class_name: str = "gvisor"
    litellm_base_url: str = "http://litellm:4000"
    litellm_master_key: str = ""
    engine_models: dict[str, list[str]] = {"claude_code": [], "codex": []}
    pvc_prefix: str = "ah"
    named_workspaces: dict[str, str] | None = None
    execution_deadline_check_interval_seconds: int = 60
    always_on_enabled: bool = False
    temporal_host: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "agui-harness"
    memory_model: str = "claude-default"
    embedding_model: str = "text-embedding-v4"
    embedding_dimensions: int = 1024
    webhook_sources: dict[str, WebhookSource] = {}

    @field_validator("webhook_sources", mode="before")
    @classmethod
    def parse_webhook_sources(cls, v: Any) -> Any:
        if v is None:
            return {}
        if isinstance(v, str):
            try:
                v = json.loads(v)
            except json.JSONDecodeError as e:
                raise ValueError(f"Invalid JSON in webhook_sources: {e}") from e
        if not isinstance(v, dict):
            raise TypeError("webhook_sources must be an object/dictionary")

        validated = {}
        for name, source in v.items():
            validated[name] = _validate_webhook_source(source)
        return validated
