import pytest
import json
from unittest.mock import Mock
from agui_harness.config import Settings
from agui_harness.store.webhook_sources import WebhookSource
from agui_harness.api.app import create_app


def test_webhook_sources_defaults_empty():
    settings = Settings()
    assert settings.webhook_sources == {}


def test_webhook_sources_valid_config(monkeypatch):
    valid_config = {
        "test_source": {
            "token_hash": "a" * 64,
            "user_id": "test-user",
            "thread_id": "test-thread"
        }
    }
    monkeypatch.setenv("AH_WEBHOOK_SOURCES", json.dumps(valid_config))
    settings = Settings()
    assert len(settings.webhook_sources) == 1
    source = settings.webhook_sources["test_source"]
    assert isinstance(source, WebhookSource)
    assert source.token_hash == "a" * 64
    assert source.user_id == "test-user"
    assert source.thread_id == "test-thread"


def test_webhook_sources_invalid_hash_length(monkeypatch):
    invalid_config = {
        "test_source": {
            "token_hash": "a" * 63,
            "user_id": "test-user",
            "thread_id": "test-thread"
        }
    }
    monkeypatch.setenv("AH_WEBHOOK_SOURCES", json.dumps(invalid_config))
    with pytest.raises(ValueError):
        Settings()


def test_webhook_sources_invalid_hash_chars(monkeypatch):
    invalid_config = {
        "test_source": {
            "token_hash": "g" * 64,  # 'g' is not a valid hex char
            "user_id": "test-user",
            "thread_id": "test-thread"
        }
    }
    monkeypatch.setenv("AH_WEBHOOK_SOURCES", json.dumps(invalid_config))
    with pytest.raises(ValueError):
        Settings()


def test_webhook_sources_missing_required_field(monkeypatch):
    invalid_config = {
        "test_source": {
            "token_hash": "a" * 64,
            # missing user_id
            "thread_id": "test-thread"
        }
    }
    monkeypatch.setenv("AH_WEBHOOK_SOURCES", json.dumps(invalid_config))
    with pytest.raises(ValueError):
        Settings()


def test_create_app_injection_compatibility():
    mock_runs = Mock()
    mock_approvals = Mock()
    mock_recovery = Mock()
    test_source = WebhookSource(
        token_hash="b" * 64,
        user_id="injected-user",
        thread_id="injected-thread"
    )
    app = create_app(
        runs=mock_runs,
        approvals=mock_approvals,
        recovery=mock_recovery,
        webhook_sources={"injected": test_source}
    )
    assert app.state.webhook_sources == {"injected": test_source}


def test_create_app_production_mode_parses_env(monkeypatch):
    mock_runs = Mock()
    mock_approvals = Mock()
    mock_recovery = Mock()
    valid_config = {
        "env_source": {
            "token_hash": "c" * 64,
            "user_id": "env-user",
            "thread_id": "env-thread"
        }
    }
    monkeypatch.setenv("AH_WEBHOOK_SOURCES", json.dumps(valid_config))
    monkeypatch.setenv("AH_LITELLM_MASTER_KEY", "test-key")  # Avoid validation error
    # Create settings explicitly so we can pass them via mock_runs
    settings = Settings()
    mock_runs.settings = settings
    app = create_app(
        runs=mock_runs,
        approvals=mock_approvals,
        recovery=mock_recovery,
        webhook_sources=None  # Explicitly None to use settings
    )
    assert "env_source" in app.state.webhook_sources
    source = app.state.webhook_sources["env_source"]
    assert isinstance(source, WebhookSource)
    assert source.user_id == "env-user"


def test_create_app_defaults_to_empty(monkeypatch):
    mock_runs = Mock()
    mock_approvals = Mock()
    mock_recovery = Mock()
    monkeypatch.setenv("AH_LITELLM_MASTER_KEY", "test-key")  # Avoid validation error
    settings = Settings()
    mock_runs.settings = settings
    app = create_app(
        runs=mock_runs,
        approvals=mock_approvals,
        recovery=mock_recovery
    )
    assert app.state.webhook_sources == {}
