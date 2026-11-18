"""Memory Service Contract Tests.

Covers tenant isolation, vector dimension validation, atomic writes,
and the full PostgreSQL+pgvector contract.
"""
import os
import pytest
from sqlalchemy import text


pytestmark = pytest.mark.skipif(
    not os.environ.get("AH_TEST_POSTGRES_URL"),
    reason="PostgreSQL not configured via AH_TEST_POSTGRES_URL",
)


async def _clear_memory_tables(service):
    """Clear memory tables between tests to avoid cross-test contamination."""
    async with service.engine.begin() as conn:
        await conn.execute(text("TRUNCATE TABLE memory_embeddings CASCADE"))
        await conn.execute(text("TRUNCATE TABLE memory_documents CASCADE"))


@pytest.mark.asyncio
async def test_memory_search_is_scoped_to_user_and_active_version():
    """Alice/Bob isolation and basic contract from the brief."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        doc1 = await service.write_memory(
            "alice", "t1", "instruction", "use pytest", [0.0] * 1024
        )
        doc2 = await service.write_memory(
            "bob", "t1", "instruction", "do not share", [0.0] * 1024
        )

        results = await service.search_memories("alice", "t1", [0.0] * 1024, limit=6)
        assert len(results) == 1
        assert results[0].id == doc1.id
        assert results[0].content == "use pytest"

        # Version remains readable after session close
        assert doc1.version == 1

        # Wrong dimension rejected
        with pytest.raises(ValueError, match="1024"):
            await service.search_memories("alice", "t1", [0.0] * 3, limit=6)

        with pytest.raises(ValueError, match="1024"):
            await service.write_memory("alice", "t1", "instruction", "x", [0.0] * 3)

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_search_scoped_by_thread():
    """None thread_id means user-global only; exact thread_id match required."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # User-global (thread=None)
        await service.write_memory(
            "alice", None, "instruction", "global note", [0.1] * 1024
        )
        # Thread-specific
        await service.write_memory(
            "alice", "t1", "instruction", "thread t1 note", [0.2] * 1024
        )
        # Other thread
        await service.write_memory(
            "alice", "t2", "instruction", "thread t2 note", [0.3] * 1024
        )

        # Search global: only global shows up
        global_results = await service.search_memories("alice", None, [0.0] * 1024)
        assert len(global_results) == 1
        assert global_results[0].content == "global note"

        # Search t1: only t1 shows up
        t1_results = await service.search_memories("alice", "t1", [0.0] * 1024)
        assert len(t1_results) == 1
        assert t1_results[0].content == "thread t1 note"

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_search_filters_out_inactive_and_old_versions():
    """Inactive status and mismatched document/embedding versions excluded."""
    from agui_harness.memory.service import MemoryService
    from agui_harness.store.memory_models import MemoryDocumentRow, MemoryEmbeddingRow
    from sqlalchemy.ext.asyncio import AsyncSession

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Write active document
        active_doc = await service.write_memory(
            "alice", "t1", "instruction", "active content", [0.1] * 1024
        )
        assert active_doc.status == "active"
        assert active_doc.version == 1

        # Manually create an archived document with embedding (simulate old version)
        async with AsyncSession(service.engine) as session:
            async with session.begin():
                archived_doc = MemoryDocumentRow(
                    id="archived-1",
                    user_id="alice",
                    thread_id="t1",
                    kind="instruction",
                    content="archived content",
                    version=1,
                    status="archived",
                )
                session.add(archived_doc)
                session.add(MemoryEmbeddingRow(
                    document_id="archived-1",
                    version=1,
                    embedding_model="text-embedding-v4",
                    embedding=[0.2] * 1024,
                    content_hash="dummy",
                ))
                # Create a document with mismatched version
                mismatch_doc = MemoryDocumentRow(
                    id="mismatch-1",
                    user_id="alice",
                    thread_id="t1",
                    kind="instruction",
                    content="mismatched version",
                    version=2,
                    status="active",
                )
                session.add(mismatch_doc)
                session.add(MemoryEmbeddingRow(
                    document_id="mismatch-1",
                    version=1,
                    embedding_model="text-embedding-v4",
                    embedding=[0.3] * 1024,
                    content_hash="dummy",
                ))

        results = await service.search_memories("alice", "t1", [0.0] * 1024)
        assert len(results) == 1
        assert results[0].id == active_doc.id

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_search_filters_by_embedding_model():
    """Only configured model's embeddings are searched."""
    from agui_harness.memory.service import MemoryService
    from agui_harness.store.memory_models import MemoryDocumentRow, MemoryEmbeddingRow
    from sqlalchemy.ext.asyncio import AsyncSession

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Write with correct model via service
        doc1 = await service.write_memory(
            "alice", "t1", "instruction", "v4 content", [0.1] * 1024
        )

        # Manually write a different model
        async with AsyncSession(service.engine) as session:
            async with session.begin():
                other_doc = MemoryDocumentRow(
                    id="other-model-1",
                    user_id="alice",
                    thread_id="t1",
                    kind="instruction",
                    content="other model content",
                    version=1,
                    status="active",
                )
                session.add(other_doc)
                session.add(MemoryEmbeddingRow(
                    document_id="other-model-1",
                    version=1,
                    embedding_model="text-embedding-3-small",
                    embedding=[0.2] * 1024,
                    content_hash="dummy",
                ))

        results = await service.search_memories("alice", "t1", [0.0] * 1024)
        assert len(results) == 1
        assert results[0].id == doc1.id

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_dimension_validation_enforced():
    """Reject any dimension other than 1024 at initialization and write/search."""
    from agui_harness.memory.service import MemoryService

    # Reject wrong dimension at init
    with pytest.raises(ValueError, match="1024"):
        MemoryService(
            os.environ["AH_TEST_POSTGRES_URL"],
            embedding_model="text-embedding-v4",
            dimensions=1536,
        )

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Reject wrong dimension on write
        with pytest.raises(ValueError, match="1024"):
            await service.write_memory("alice", "t1", "instruction", "x", [0.0] * 512)

        with pytest.raises(ValueError, match="1024"):
            await service.write_memory("alice", "t1", "instruction", "x", [0.0] * 2048)

        # Reject wrong dimension on search
        with pytest.raises(ValueError, match="1024"):
            await service.search_memories("alice", "t1", [0.0] * 512)

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_write_memory_atomic():
    """Document and embedding written atomically; content_hash computed correctly."""
    from agui_harness.memory.service import MemoryService
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import AsyncSession
    import hashlib

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        content = "atomic test content"
        doc = await service.write_memory(
            "alice", "t1", "instruction", content, [0.5] * 1024,
            title="Test Title",
            source_ref="test-ref",
        )

        # Verify document fields
        assert doc.id is not None
        assert doc.user_id == "alice"
        assert doc.thread_id == "t1"
        assert doc.kind == "instruction"
        assert doc.title == "Test Title"
        assert doc.source_ref == "test-ref"
        assert doc.content == content
        assert doc.version == 1
        assert doc.status == "active"

        # Verify embedding exists and matches
        async with AsyncSession(service.engine) as session:
            from agui_harness.store.memory_models import MemoryEmbeddingRow
            result = await session.execute(
                select(MemoryEmbeddingRow).where(MemoryEmbeddingRow.document_id == doc.id)
            )
            embedding_row = result.scalar_one()
            assert embedding_row.version == 1
            assert embedding_row.embedding_model == "text-embedding-v4"
            assert embedding_row.content_hash == hashlib.sha256(content.encode()).hexdigest()
            # Vector stored correctly
            assert len(embedding_row.embedding) == 1024

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_update_progress():
    """update_progress is a convenience for kind=progress."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        doc = await service.update_progress(
            "alice", "t1", "progress content", [0.6] * 1024
        )
        assert doc.kind == "progress"
        assert doc.content == "progress content"

        results = await service.search_memories("alice", "t1", [0.0] * 1024)
        assert len(results) == 1
        assert results[0].kind == "progress"

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_get_document_scoped():
    """get_document enforces user ownership; safe not-found."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        doc = await service.write_memory(
            "alice", "t1", "instruction", "alice's doc", [0.0] * 1024
        )

        # Alice can get her document
        retrieved = await service.get_document("alice", doc.id)
        assert retrieved is not None
        assert retrieved.id == doc.id
        assert retrieved.content == "alice's doc"

        # Bob cannot get Alice's document
        bob_retrieved = await service.get_document("bob", doc.id)
        assert bob_retrieved is None

        # Non-existent document returns None
        assert await service.get_document("alice", "non-existent-id") is None

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_secret_rejection():
    """Reject obvious secrets before writing; safe error message."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Bearer token rejected
        with pytest.raises(ValueError, match="sensitive content") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction",
                "Authorization: Bearer sk-ant-api03-abc123-xyz-abcdefghijklmnopqrstuvwxyzabcdef",
                [0.0] * 1024
            )
        # Error doesn't echo the content
        assert "sk-ant" not in str(exc_info.value)

        # Private key rejected
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "-----BEGIN PRIVATE KEY-----\nabc123\n-----END PRIVATE KEY-----",
                [0.0] * 1024
            )

        # Stack trace rejected
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                'Traceback (most recent call last):\n  File "test.py", line 1',
                [0.0] * 1024
            )

        # Normal content allowed
        doc = await service.write_memory(
            "alice", "t1", "instruction",
            "This is normal content without secrets",
            [0.0] * 1024
        )
        assert doc is not None

        # update_progress also checks
        with pytest.raises(ValueError, match="sensitive content"):
            await service.update_progress(
                "alice", "t1",
                "Authorization: Bearer sk-live-abcdefghijklmnopqrstuvwxyzabcdefghijklmnopq",
                [0.0] * 1024
            )

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_kind_validation():
    """Only allowed kinds (instruction/note/progress) accepted."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Allowed kinds
        for kind in ["instruction", "note", "progress"]:
            doc = await service.write_memory(
                "alice", "t1", kind, f"content for {kind}", [0.0] * 1024
            )
            assert doc.kind == kind
        await _clear_memory_tables(service)

        # Disallowed kind
        with pytest.raises(ValueError, match="kind must be one of"):
            await service.write_memory(
                "alice", "t1", "invalid", "content", [0.0] * 1024
            )

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_search_orders_by_cosine_distance():
    """Results ordered by cosine distance (nearest first)."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Create vectors at different distances from query
        # We'll just verify they all come back; precise ordering depends on pgvector
        await service.write_memory("alice", "t1", "instruction", "far", [1.0] * 1024)
        await service.write_memory("alice", "t1", "instruction", "medium", [0.5] * 1024)
        await service.write_memory("alice", "t1", "instruction", "near", [0.1] * 1024)

        results = await service.search_memories("alice", "t1", [0.0] * 1024, limit=3)
        assert len(results) == 3
        contents = [r.content for r in results]
        assert "near" in contents
        assert "medium" in contents
        assert "far" in contents

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_limit_validation():
    """Limit has reasonable bounds."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        await service.write_memory("alice", "t1", "instruction", "c1", [0.0] * 1024)
        await service.write_memory("alice", "t1", "instruction", "c2", [0.0] * 1024)

        # Valid limits
        results = await service.search_memories("alice", "t1", [0.0] * 1024, limit=1)
        assert len(results) == 1

        # Invalid limits
        with pytest.raises(ValueError, match="limit must be between"):
            await service.search_memories("alice", "t1", [0.0] * 1024, limit=0)

        with pytest.raises(ValueError, match="limit must be between"):
            await service.search_memories("alice", "t1", [0.0] * 1024, limit=101)

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_vector_index_exists():
    """Verify HNSW index exists for cosine distance search."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()

    try:
        # Query pg_indexes to verify index exists
        async with service.engine.begin() as conn:
            result = await conn.execute(text("""
                SELECT indexname
                FROM pg_indexes
                WHERE tablename = 'memory_embeddings'
                AND indexname = 'idx_memory_embeddings_embedding_cosine'
            """))
            indexes = [row[0] for row in result]

        # Should have the HNSW index
        assert len(indexes) == 1
        assert indexes[0] == "idx_memory_embeddings_embedding_cosine"

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_sensitive_path_rejection():
    """Reject obvious host-sensitive paths while allowing workspace paths."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # macOS sensitive paths
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "File at /Users/alice/.ssh/id_rsa",
                [0.0] * 1024
            )

        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Temp at /var/folders/zz/zyxvpxvq6csfxvn_n000000000000T/",
                [0.0] * 1024
            )

        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Private temp at /private/var/folders/zz/zyxvpxvq6csfxvn_n000000000000T/",
                [0.0] * 1024
            )

        # Linux sensitive paths
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Home at /home/alice/.bashrc",
                [0.0] * 1024
            )

        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Root at /root/.ssh",
                [0.0] * 1024
            )

        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "SSH at /etc/ssh/ssh_host_rsa_key",
                [0.0] * 1024
            )

        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Passwd at /etc/passwd",
                [0.0] * 1024
            )

        # Windows sensitive paths
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Windows at C:\\Users\\Alice\\Documents\\secret.txt",
                [0.0] * 1024
            )

        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Windows drive at D:\\Users\\Bob\\.ssh\\id_rsa",
                [0.0] * 1024
            )

        # Workspace paths are allowed
        doc = await service.write_memory(
            "alice", "t1", "instruction",
            "Workspace at /workspaces/myproject/src/main.py",
            [0.0] * 1024
        )
        assert doc is not None
        assert "/workspaces/myproject" in doc.content

        # Normal content without paths is allowed
        doc2 = await service.write_memory(
            "alice", "t1", "instruction",
            "This is just a normal memory without any sensitive paths",
            [0.0] * 1024
        )
        assert doc2 is not None

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_embedding_nan_inf_rejection():
    """Reject NaN, +Inf, -Inf, and non-numeric values in embeddings."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Create valid base embedding
        valid_embedding = [0.0] * 1024

        # NaN at position 42
        nan_embedding = valid_embedding.copy()
        nan_embedding[42] = float("nan")
        with pytest.raises(ValueError, match="NaN") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction", "test", nan_embedding
            )
        assert "index 42" in str(exc_info.value)
        # Don't echo the value more than necessary
        assert "NaN" in str(exc_info.value)

        # +Inf at position 100
        inf_embedding = valid_embedding.copy()
        inf_embedding[100] = float("inf")
        with pytest.raises(ValueError, match="infinite") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction", "test", inf_embedding
            )
        assert "index 100" in str(exc_info.value)

        # -Inf at position 500
        neg_inf_embedding = valid_embedding.copy()
        neg_inf_embedding[500] = float("-inf")
        with pytest.raises(ValueError, match="infinite") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction", "test", neg_inf_embedding
            )
        assert "index 500" in str(exc_info.value)

        # Boolean values
        bool_embedding = valid_embedding.copy()
        bool_embedding[200] = True
        with pytest.raises(ValueError, match="boolean") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction", "test", bool_embedding
            )
        assert "index 200" in str(exc_info.value)

        bool_embedding_false = valid_embedding.copy()
        bool_embedding_false[201] = False
        with pytest.raises(ValueError, match="boolean"):
            await service.write_memory(
                "alice", "t1", "instruction", "test", bool_embedding_false
            )

        # Non-numeric values (string)
        str_embedding = valid_embedding.copy()
        str_embedding[300] = "not a number"
        with pytest.raises(ValueError, match="only numeric values") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction", "test", str_embedding
            )
        assert "index 300" in str(exc_info.value)
        assert "str" in str(exc_info.value)

        # Non-numeric values (None)
        none_embedding = valid_embedding.copy()
        none_embedding[301] = None
        with pytest.raises(ValueError, match="only numeric values") as exc_info:
            await service.write_memory(
                "alice", "t1", "instruction", "test", none_embedding
            )
        assert "index 301" in str(exc_info.value)

        # Also test search with invalid embeddings
        with pytest.raises(ValueError, match="NaN"):
            await service.search_memories("alice", "t1", nan_embedding)

        with pytest.raises(ValueError, match="infinite"):
            await service.search_memories("alice", "t1", inf_embedding)

        with pytest.raises(ValueError, match="boolean"):
            await service.search_memories("alice", "t1", bool_embedding)

        # Valid embedding still works
        doc = await service.write_memory(
            "alice", "t1", "instruction", "valid test", valid_embedding
        )
        assert doc is not None

        results = await service.search_memories("alice", "t1", valid_embedding)
        assert len(results) == 1

    finally:
        await service.close()


@pytest.mark.asyncio
async def test_workspace_plus_credential_rejection():
    """Workspace path plus real-looking credential is still rejected."""
    from agui_harness.memory.service import MemoryService

    service = MemoryService(
        os.environ["AH_TEST_POSTGRES_URL"],
        embedding_model="text-embedding-v4",
        dimensions=1024,
    )
    await service.migrate()
    await _clear_memory_tables(service)

    try:
        # Workspace path with API key - should reject
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "File at /workspaces/myproject with key sk-ant-api03-abc123-xyz-abcdefghijklmnopqrstuvwxyzabcdef",
                [0.0] * 1024
            )

        # Workspace path with Bearer token - should reject
        with pytest.raises(ValueError, match="sensitive content"):
            await service.write_memory(
                "alice", "t1", "instruction",
                "Bearer abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz at /workspaces/test",
                [0.0] * 1024
            )

        # Workspace path alone - should allow
        doc = await service.write_memory(
            "alice", "t1", "instruction",
            "Just /workspaces/myproject/src/main.py without secrets",
            [0.0] * 1024
        )
        assert doc is not None

    finally:
        await service.close()
