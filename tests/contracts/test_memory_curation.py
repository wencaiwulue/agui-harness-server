"""Memory Curation PostgreSQL+pgvector Contract Tests.

Requires AH_TEST_POSTGRES_URL and uses throwaway pgvector/pgvector:pg17.

Covers:
- First/second curated versions
- Source/history preservation
- Wrong dimension/secret output leave previous versions unchanged
- Failed history recorded
- Concurrent curate race with actual advisory lock
"""
import asyncio
import os

import pytest
from sqlalchemy import select, text

from agui_harness.memory.service import MemoryService
from agui_harness.store.memory_models import MemoryCurationRow, MemoryDocumentRow

pytestmark = pytest.mark.skipif(
    not os.environ.get("AH_TEST_POSTGRES_URL"),
    reason="PostgreSQL not configured via AH_TEST_POSTGRES_URL",
)


async def _clear_memory_tables(service):
    """Clear memory tables between tests to avoid cross-test contamination."""
    async with service.engine.begin() as conn:
        await conn.execute(text("TRUNCATE TABLE memory_embeddings CASCADE"))
        await conn.execute(text("TRUNCATE TABLE memory_documents CASCADE"))
        await conn.execute(text("TRUNCATE TABLE memory_curations CASCADE"))


class FakeSummaryClient:
    """Fake summary client for testing."""
    def __init__(self, summary: str = "curated summary", embedding: list[float] | None = None):
        self.summary = summary
        self.embedding = embedding if embedding is not None else [0.5] * 1024
        self.call_count = 0

    async def complete(self, prompt: str) -> str:
        self.call_count += 1
        return self.summary

    async def embed(self, text: str) -> list[float]:
        return self.embedding


@pytest.mark.asyncio
async def test_curation_first_version_is_1_second_is_2():
    """First curated_version=1, second=2 with PostgreSQL."""
    client = FakeSummaryClient()
    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client,
        memory_model="claude-default",
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Write source
        await service.write_memory("alice", None, "note", "test fact", [0.0] * 1024)

        # First curation
        result1 = await service.curate("alice")
        assert result1.status == "done"
        assert result1.curated_version == 1

        # Second curation
        result2 = await service.curate("alice")
        assert result2.status == "done"
        assert result2.curated_version == 2

        # Verify both exist in database
        async with service._session_factory() as session:
            docs = list((await session.scalars(
                select(MemoryDocumentRow).where(
                    MemoryDocumentRow.user_id == "alice",
                    MemoryDocumentRow.title == "curated",
                ).order_by(MemoryDocumentRow.created_at)
            )).all())
            assert len(docs) == 2
            assert docs[0].version == 1
            assert docs[1].version == 2
            assert docs[0].status == "superseded"
            assert docs[1].status == "active"

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_curation_source_remains_unchanged_and_active():
    """Source notes remain active and unchanged after curation."""
    client = FakeSummaryClient()
    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client,
        memory_model="claude-default",
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        source = await service.write_memory(
            "alice", "t1", "instruction", "original content", [0.0] * 1024,
            title="source title", source_ref="user-added"
        )

        # Curation
        await service.curate("alice")
        await service.curate("alice")

        # Verify source unchanged
        source_after = await service.get_document("alice", source.id)
        assert source_after is not None
        assert source_after.status == "active"
        assert source_after.content == "original content"
        assert source_after.title == "source title"
        assert source_after.source_ref == "user-added"
        assert source_after.version == 1

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_wrong_dimension_produces_no_curated_write_preserves_previous():
    """Wrong dimension leaves previous curated note unchanged, records failed history."""
    client_good = FakeSummaryClient()
    client_bad = FakeSummaryClient(embedding=[0.0] * 1536)

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client_good,
        memory_model="claude-default",
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Write source
        source = await service.write_memory("alice", None, "note", "fact", [0.0] * 1024)

        # First successful curation
        result1 = await service.curate("alice")
        assert result1.status == "done"
        assert result1.curated_version == 1

        # Get first curated note
        async with service._session_factory() as session:
            first_curated = (await session.scalars(
                select(MemoryDocumentRow).where(
                    MemoryDocumentRow.user_id == "alice",
                    MemoryDocumentRow.title == "curated",
                )
            )).one()
            assert first_curated.status == "active"
            assert first_curated.version == 1

        # Now try with wrong dimension
        service.summary_client = client_bad
        result2 = await service.curate("alice")
        assert result2.status == "failed"

        # Verify first curated note still active
        async with service._session_factory() as session:
            curated = list((await session.scalars(
                select(MemoryDocumentRow).where(
                    MemoryDocumentRow.user_id == "alice",
                    MemoryDocumentRow.title == "curated",
                )
            )).all())
            assert len(curated) == 1
            assert curated[0].status == "active"
            assert curated[0].version == 1

        # Verify failed history
        async with service._session_factory() as session:
            history = list((await session.scalars(
                select(MemoryCurationRow).where(
                    MemoryCurationRow.user_id == "alice",
                ).order_by(MemoryCurationRow.started_at)
            )).all())
            assert len(history) == 2
            assert history[0].status == "done"
            assert history[1].status == "failed"
            assert history[1].error_code == "MEMORY_MODEL_ERROR"
            # Input refs should include both the source and the first curated note
            assert source.id in history[1].input_refs
            assert len(history[1].input_refs) == 2
            assert history[1].output_refs == []

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_secret_output_produces_no_curated_write_preserves_previous():
    """Summary with secrets leaves previous curated note unchanged, records failed history."""
    client_good = FakeSummaryClient()
    client_bad = FakeSummaryClient(summary="summary with sk-ant-api03-abc123-def456-ghi789 secret")

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client_good,
        memory_model="claude-default",
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        await service.write_memory("alice", None, "note", "fact", [0.0] * 1024)

        # First successful curation
        await service.curate("alice")

        # Now try with secret output
        service.summary_client = client_bad
        result = await service.curate("alice")
        assert result.status == "failed"

        # Verify only one curated note still active
        async with service._session_factory() as session:
            curated = list((await session.scalars(
                select(MemoryDocumentRow).where(
                    MemoryDocumentRow.user_id == "alice",
                    MemoryDocumentRow.title == "curated",
                )
            )).all())
            assert len(curated) == 1
            assert curated[0].status == "active"

        # Verify failed history
        async with service._session_factory() as session:
            history = list((await session.scalars(
                select(MemoryCurationRow).where(
                    MemoryCurationRow.user_id == "alice",
                    MemoryCurationRow.status == "failed",
                )
            )).all())
            assert len(history) == 1
            assert history[0].error_code == "MEMORY_MODEL_ERROR"

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_concurrent_curation_race_produces_distinct_versions():
    """Concurrent curate calls with advisory lock produce sequential distinct versions."""
    # Use a client that waits a bit to increase race window
    class SlowFakeSummaryClient:
        def __init__(self, delay: float = 0.05):
            self.delay = delay
            self.call_count = 0

        async def complete(self, prompt: str) -> str:
            self.call_count += 1
            await asyncio.sleep(self.delay)
            return f"curated v{self.call_count}"

        async def embed(self, text: str) -> list[float]:
            return [0.1 + self.call_count * 0.01] * 1024

    client = SlowFakeSummaryClient(delay=0.02)
    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client,
        memory_model="claude-default",
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Write source first
        await service.write_memory("alice", None, "note", "test fact", [0.0] * 1024)

        # Launch 5 concurrent curations
        results = await asyncio.gather(*[
            service.curate("alice")
            for _ in range(5)
        ])

        # Collect versions
        versions = sorted([r.curated_version for r in results if r.status == "done"])
        # Should be exactly 1-5
        assert versions == [1, 2, 3, 4, 5]

        # Verify in database - exactly 5 curated notes, last active
        async with service._session_factory() as session:
            docs = list((await session.scalars(
                select(MemoryDocumentRow).where(
                    MemoryDocumentRow.user_id == "alice",
                    MemoryDocumentRow.title == "curated",
                ).order_by(MemoryDocumentRow.version)
            )).all())
            assert len(docs) == 5
            for i, doc in enumerate(docs):
                assert doc.version == i + 1
                if i < 4:
                    assert doc.status == "superseded"
            assert docs[-1].status == "active"

        # Verify history has 5 done entries
        async with service._session_factory() as session:
            history = list((await session.scalars(
                select(MemoryCurationRow).where(
                    MemoryCurationRow.user_id == "alice",
                    MemoryCurationRow.status == "done",
                ).order_by(MemoryCurationRow.started_at)
            )).all())
            assert len(history) == 5

    finally:
        await service.close()
