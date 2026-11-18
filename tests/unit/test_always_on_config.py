from agui_harness.config import Settings


def test_always_on_defaults_are_safe():
    settings = Settings(always_on_enabled=False)
    assert settings.always_on_enabled is False
    assert settings.temporal_host == "localhost:7233"
    assert settings.temporal_namespace == "default"
    assert settings.temporal_task_queue == "agui-harness"
    assert settings.memory_model == "claude-default"
    assert settings.embedding_model == "text-embedding-v4"
    assert settings.embedding_dimensions == 1024
