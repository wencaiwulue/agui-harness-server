"""Memory Summary Client - protocol and LiteLLM implementation.

Provides:
- SummaryClient: Protocol with complete/embed methods
- LiteLLMSummaryClient: Production implementation
- FakeSummaryClient: Testing implementation
"""
from collections.abc import Sequence
from typing import Protocol

import httpx


class SummaryClient(Protocol):
    """Protocol for summary generation and embedding clients."""

    async def complete(self, prompt: str) -> str:
        """Generate a summary from a prompt.

        Args:
            prompt: The prompt to process (no secrets logged)

        Returns:
            Generated summary text

        Raises:
            RuntimeError: With safe error code MEMORY_MODEL_ERROR
        """
        ...

    async def embed(self, text: str) -> Sequence[float]:
        """Generate an embedding from text.

        Args:
            text: Text to embed (no secrets logged)

        Returns:
            Embedding vector

        Raises:
            RuntimeError: With safe error code MEMORY_MODEL_ERROR
        """
        ...


class LiteLLMSummaryClient:
    """LiteLLM-based summary client using httpx."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        completion_model: str = "claude-default",
        embedding_model: str = "text-embedding-v4",
    ):
        """Initialize LiteLLM client.

        Args:
            base_url: LiteLLM server base URL
            api_key: API key for authentication
            completion_model: Model name for completions
            embedding_model: Model name for embeddings
        """
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.completion_model = completion_model
        self.embedding_model = embedding_model

    async def complete(self, prompt: str) -> str:
        """Generate a summary via LiteLLM chat completions."""
        try:
            async with httpx.AsyncClient(timeout=120.0, trust_env=False) as client:
                response = await client.post(
                    f"{self.base_url}/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {self.api_key}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": self.completion_model,
                        "messages": [{"role": "user", "content": prompt}],
                        "temperature": 0.0,
                    },
                )
                response.raise_for_status()
                data = response.json()
                return data["choices"][0]["message"]["content"]
        except (httpx.HTTPError, OSError, ValueError, TypeError, AttributeError, LookupError):
            # Never expose exception details
            raise RuntimeError("MEMORY_MODEL_ERROR")

    async def embed(self, text: str) -> Sequence[float]:
        """Generate an embedding via LiteLLM embeddings."""
        try:
            async with httpx.AsyncClient(timeout=120.0, trust_env=False) as client:
                response = await client.post(
                    f"{self.base_url}/v1/embeddings",
                    headers={
                        "Authorization": f"Bearer {self.api_key}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": self.embedding_model,
                        "input": text,
                    },
                )
                response.raise_for_status()
                data = response.json()
                return data["data"][0]["embedding"]
        except (httpx.HTTPError, OSError, ValueError, TypeError, AttributeError, LookupError):
            # Never expose exception details
            raise RuntimeError("MEMORY_MODEL_ERROR")


class FakeSummaryClient:
    """Fake summary client for testing."""

    def __init__(
        self,
        summary: str = "Curated memory summary",
        embedding: Sequence[float] | None = None,
    ):
        """Initialize fake client.

        Args:
            summary: Fixed summary to return
            embedding: Fixed embedding to return (default: 1024 zeros)
        """
        self.summary = summary
        self.embedding = embedding if embedding is not None else [0.0] * 1024

    async def complete(self, prompt: str) -> str:
        """Return fixed summary."""
        return self.summary

    async def embed(self, text: str) -> Sequence[float]:
        """Return fixed embedding."""
        return self.embedding
