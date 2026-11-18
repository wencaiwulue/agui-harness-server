from pydantic_settings import BaseSettings, SettingsConfigDict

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
