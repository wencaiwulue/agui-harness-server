"""LiteLLM Client Contract Tests.

Covers:
- SummaryClient protocol implementation
- Upstream failures sanitized to MEMORY_MODEL_ERROR
- No leakage of keys/prompts/responses
- Successful HTTP-level requests with respx
"""
import json
import os
from unittest.mock import patch

import pytest
import respx


@pytest.fixture(autouse=True)
def disable_proxy():
    """Disable proxy settings during tests."""
    old_env = {}
    for key in list(os.environ.keys()):
        if key.lower().endswith('_proxy'):
            old_env[key] = os.environ.pop(key)
    yield
    # Restore
    for key, value in old_env.items():
        os.environ[key] = value


def test_litellm_client_implements_protocol():
    """LiteLLMSummaryClient follows the SummaryClient protocol correctly."""
    from typing import Protocol

    from agui_harness.memory.client import LiteLLMSummaryClient, SummaryClient

    # Verify SummaryClient is a Protocol with expected methods
    assert isinstance(SummaryClient, type(Protocol))
    assert hasattr(SummaryClient, 'complete')
    assert hasattr(SummaryClient, 'embed')

    # Verify LiteLLMSummaryClient has the methods
    client = LiteLLMSummaryClient(
        base_url="https://api.example.com",
        api_key="sk-ant-api03-test-secret",
    )

    assert hasattr(client, 'complete') and callable(client.complete)
    assert hasattr(client, 'embed') and callable(client.embed)


@pytest.mark.asyncio
async def test_litellm_client_failure_sanitized():
    """LiteLLMSummaryClient failures raise RuntimeError with safe message only."""
    from agui_harness.memory.client import LiteLLMSummaryClient

    client = LiteLLMSummaryClient(
        base_url="https://api.example.com",
        api_key="sk-ant-api03-test-secret",
    )

    # Patch the entire httpx client to raise exceptions
    with patch('httpx.AsyncClient') as mock_client_class:
        mock_client = mock_client_class.return_value.__aenter__.return_value
        mock_client.post.side_effect = Exception("Network timeout to 10.0.0.1:8443 with secret=xyz")

        # Call complete - should fail with safe error only
        with pytest.raises(RuntimeError) as exc_info:
            await client.complete("Test prompt with secret info")

        # Verify error is exactly MEMORY_MODEL_ERROR with no leakage
        assert str(exc_info.value) == "MEMORY_MODEL_ERROR"
        assert "timeout" not in str(exc_info.value).lower()
        assert "10.0.0.1" not in str(exc_info.value)
        assert "secret" not in str(exc_info.value).lower()
        assert "xyz" not in str(exc_info.value)

    # Now test embed failure
    with patch('httpx.AsyncClient') as mock_client_class:
        mock_client = mock_client_class.return_value.__aenter__.return_value
        mock_client.post.side_effect = Exception("Another failure with API key exposed")

        with pytest.raises(RuntimeError) as exc_info:
            await client.embed("Text to embed with secret")

        assert str(exc_info.value) == "MEMORY_MODEL_ERROR"
        assert "API" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_fake_summary_client():
    """FakeSummaryClient works correctly for testing."""
    from agui_harness.memory.client import FakeSummaryClient

    client = FakeSummaryClient(
        summary="Test curated summary",
        embedding=[0.1] * 1024,
    )

    # Complete returns fixed summary
    result = await client.complete("Any prompt")
    assert result == "Test curated summary"

    # Embed returns fixed embedding
    result = await client.embed("Any text")
    assert result == [0.1] * 1024

    # Default values work
    default_client = FakeSummaryClient()
    assert await default_client.complete("") == "Curated memory summary"
    assert len(await default_client.embed("")) == 1024


@pytest.mark.asyncio
@respx.mock
async def test_litellm_client_complete_success():
    """LiteLLMSummaryClient complete makes proper HTTP request to /v1/chat/completions."""
    from agui_harness.memory.client import LiteLLMSummaryClient

    client = LiteLLMSummaryClient(
        base_url="https://api.example.com",
        api_key="sk-ant-api03-test-secret",
        completion_model="claude-3-haiku",
        embedding_model="text-embedding-v4",
    )

    # Mock the chat completions endpoint
    mock_route = respx.post("https://api.example.com/v1/chat/completions").respond(
        status_code=200,
        json={
            "choices": [
                {"message": {"content": "Test curated summary"}}
            ]
        }
    )

    result = await client.complete("Test prompt with some content")
    assert result == "Test curated summary"

    # Verify the request was made correctly
    assert mock_route.called
    request = mock_route.calls[0].request
    assert request.headers["Authorization"] == "Bearer sk-ant-api03-test-secret"
    assert request.headers["Content-Type"] == "application/json"
    assert request.url == "https://api.example.com/v1/chat/completions"
    request_json = json.loads(request.content)
    assert request_json["model"] == "claude-3-haiku"
    assert request_json["messages"] == [{"role": "user", "content": "Test prompt with some content"}]
    assert request_json["temperature"] == 0.0


@pytest.mark.asyncio
@respx.mock
async def test_litellm_client_embed_success():
    """LiteLLMSummaryClient embed makes proper HTTP request to /v1/embeddings."""
    from agui_harness.memory.client import LiteLLMSummaryClient

    client = LiteLLMSummaryClient(
        base_url="https://api.example.com",
        api_key="sk-ant-api03-test-secret",
        completion_model="claude-3-haiku",
        embedding_model="text-embedding-v4",
    )

    # Mock the embeddings endpoint
    mock_route = respx.post("https://api.example.com/v1/embeddings").respond(
        status_code=200,
        json={
            "data": [
                {"embedding": [0.1, 0.2, 0.3] + [0.0]*1021}
            ]
        }
    )

    result = await client.embed("Test text to embed")
    assert result == [0.1, 0.2, 0.3] + [0.0]*1021

    # Verify the request was made correctly
    assert mock_route.called
    request = mock_route.calls[0].request
    assert request.headers["Authorization"] == "Bearer sk-ant-api03-test-secret"
    assert request.headers["Content-Type"] == "application/json"
    assert request.url == "https://api.example.com/v1/embeddings"
    request_json = json.loads(request.content)
    assert request_json["model"] == "text-embedding-v4"
    assert request_json["input"] == "Test text to embed"


@pytest.mark.asyncio
@respx.mock
async def test_litellm_client_complete_failure_sanitized():
    """LiteLLMSummaryClient complete failure sanitizes error even with respx."""
    from agui_harness.memory.client import LiteLLMSummaryClient

    client = LiteLLMSummaryClient(
        base_url="https://api.example.com",
        api_key="sk-ant-api03-test-secret",
    )

    # Mock a failure
    respx.post("https://api.example.com/v1/chat/completions").respond(
        status_code=500,
        text="Internal Server Error with secret details"
    )

    with pytest.raises(RuntimeError) as exc_info:
        await client.complete("Test prompt")

    assert str(exc_info.value) == "MEMORY_MODEL_ERROR"


@pytest.mark.asyncio
@respx.mock
async def test_litellm_client_embed_failure_sanitized():
    """LiteLLMSummaryClient embed failure sanitizes error even with respx."""
    from agui_harness.memory.client import LiteLLMSummaryClient

    client = LiteLLMSummaryClient(
        base_url="https://api.example.com",
        api_key="sk-ant-api03-test-secret",
    )

    # Mock a failure
    respx.post("https://api.example.com/v1/embeddings").respond(
        status_code=500,
        text="Internal Server Error with secret details"
    )

    with pytest.raises(RuntimeError) as exc_info:
        await client.embed("Test text")

    assert str(exc_info.value) == "MEMORY_MODEL_ERROR"
