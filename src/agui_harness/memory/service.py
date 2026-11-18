"""Memory Service - durable memory with pgvector retrieval.

Implements the full contract:
- write_memory: atomically store document + embedding
- search_memories: cosine similarity search with user/thread/status/model scoping
- update_progress: convenience for kind=progress
- get_document: scoped by user ownership
- close: clean up engine resources

Enforces:
- Exactly 1024 dimensions only
- Allowed kinds: instruction/note/progress
- Secret rejection for obvious credentials/keys/stack traces
- Tenant isolation (user_id filtering)
"""
from __future__ import annotations

import hashlib
import math
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Sequence

from sqlalchemy import select, text, func
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from agui_harness.store.models import Base
from agui_harness.store.memory_models import (
    MemoryDocumentRow,
    MemoryEmbeddingRow,
    MemoryCurationRow,
)
from agui_harness.memory.curation import CurationResult


# Secret patterns - focused rejection of obvious sensitive content
SECRET_PATTERNS = [
    # Anthropic API keys
    re.compile(r"sk-ant-[a-zA-Z0-9-_]{20,}", re.IGNORECASE),
    # OpenAI API keys
    re.compile(r"sk-[a-zA-Z0-9-_]{20,}", re.IGNORECASE),
    # Bearer tokens in header format
    re.compile(r"Authorization:\s*Bearer\s+[a-zA-Z0-9-_]{10,}", re.IGNORECASE),
    # Raw Bearer tokens (without header name)
    re.compile(r"Bearer\s+[a-zA-Z0-9-_]{20,}", re.IGNORECASE),
    # Private keys
    re.compile(r"-----BEGIN\s+(RSA\s+|OPENSSH\s+|EC\s+)?PRIVATE\s+KEY-----", re.IGNORECASE),
    # Stack traces
    re.compile(r"Traceback\s+\(most\s+recent\s+call\s+last\):", re.IGNORECASE),
    # macOS sensitive paths
    re.compile(r"/Users/[^/]+", re.IGNORECASE),
    re.compile(r"/var/folders/[^/]+", re.IGNORECASE),
    re.compile(r"/private/var/folders/[^/]+", re.IGNORECASE),
    # Linux sensitive paths
    re.compile(r"/home/[^/]+", re.IGNORECASE),
    re.compile(r"/root/[^/]*", re.IGNORECASE),
    re.compile(r"/etc/ssh/[^/]*", re.IGNORECASE),
    re.compile(r"/etc/passwd", re.IGNORECASE),
    # Windows sensitive paths (any drive letter)
    re.compile(r"[A-Za-z]:\\Users\\[^\\]+", re.IGNORECASE),
]

ALLOWED_KINDS = {"instruction", "note", "progress"}
MIN_LIMIT = 1
MAX_LIMIT = 100
REQUIRED_DIMENSIONS = 1024


class MemoryService:
    """Service for durable memory storage and retrieval."""

    def __init__(
        self,
        url: str,
        embedding_model: str,
        dimensions: int,
        summary_client=None,
        memory_model: str = "claude-default",
    ) -> None:
        """Initialize MemoryService.

        Args:
            url: PostgreSQL connection URL (postgresql+psycopg://...)
            embedding_model: Model name for embeddings (e.g., "text-embedding-v4")
            dimensions: Must be exactly 1024
            summary_client: Optional client for summary/embedding generation
            memory_model: Model name for memory curation

        Raises:
            ValueError: If dimensions is not exactly 1024
        """
        if dimensions != REQUIRED_DIMENSIONS:
            raise ValueError(f"dimensions must be exactly {REQUIRED_DIMENSIONS}, got {dimensions}")

        self.engine: AsyncEngine = create_async_engine(url, echo=False)
        self._session_factory = async_sessionmaker(
            self.engine,
            expire_on_commit=False,  # Keep objects readable after session close
            class_=AsyncSession,
        )
        self.embedding_model = embedding_model
        self.dimensions = dimensions
        self.summary_client = summary_client
        self.memory_model = memory_model

    async def close(self) -> None:
        """Clean up engine resources."""
        await self.engine.dispose()

    async def migrate(self) -> None:
        """Create tables and indexes.

        Creates vector extension first, then tables, then HNSW index.
        Safe to call multiple times (idempotent).
        """
        async with self.engine.begin() as conn:
            is_postgresql = conn.dialect.name == "postgresql"

            # Create vector extension first (PostgreSQL only)
            if is_postgresql:
                await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))

            # Create tables (uses shared Base with memory models imported)
            from agui_harness.store import memory_models  # noqa: F401
            await conn.run_sync(Base.metadata.create_all)

            # Create HNSW index for cosine distance if it doesn't exist (PostgreSQL only)
            if is_postgresql:
                await conn.execute(text("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM pg_indexes
                            WHERE tablename = 'memory_embeddings'
                            AND indexname = 'idx_memory_embeddings_embedding_cosine'
                        ) THEN
                            CREATE INDEX idx_memory_embeddings_embedding_cosine
                            ON memory_embeddings
                            USING hnsw (embedding vector_cosine_ops);
                        END IF;
                    END
                    $$;
                """))

    def _check_for_secrets(self, content: str) -> None:
        """Check content for obvious secrets.

        Args:
            content: Content to check

        Raises:
            ValueError: If sensitive content detected (message doesn't echo content)
        """
        for pattern in SECRET_PATTERNS:
            if pattern.search(content):
                raise ValueError("content contains potentially sensitive content; not written")

    def _validate_embedding(self, embedding: Sequence[float]) -> None:
        """Validate embedding dimensions and values.

        Args:
            embedding: Vector to validate

        Raises:
            ValueError: If embedding has wrong dimensions or invalid values
        """
        if len(embedding) != self.dimensions:
            raise ValueError(f"embedding must have {self.dimensions} dimensions, got {len(embedding)}")
        # Check for NaN, Inf, -Inf, or non-numeric values
        for i, val in enumerate(embedding):
            # Check if it's a boolean first (bool is subclass of int)
            if isinstance(val, bool):
                raise ValueError(f"embedding must not contain boolean values, got {val} at index {i}")
            # Check if it's a number
            if not isinstance(val, (int, float)):
                raise ValueError(f"embedding must contain only numeric values, got {type(val).__name__} at index {i}")
            # Check for NaN and infinity
            if math.isnan(val):
                raise ValueError(f"embedding must not contain NaN values at index {i}")
            if math.isinf(val):
                raise ValueError(f"embedding must not contain infinite values at index {i}")

    def _validate_kind(self, kind: str) -> None:
        """Validate memory kind.

        Args:
            kind: Kind to validate

        Raises:
            ValueError: If kind is not allowed
        """
        if kind not in ALLOWED_KINDS:
            raise ValueError(f"kind must be one of {sorted(ALLOWED_KINDS)}, got {kind!r}")

    async def write_memory(
        self,
        user_id: str,
        thread_id: str | None,
        kind: str,
        content: str,
        embedding: Sequence[float],
        *,
        title: str | None = None,
        source_ref: str | None = None,
    ) -> MemoryDocumentRow:
        """Write a memory document and its embedding atomically.

        Args:
            user_id: Owner of the memory
            thread_id: Thread context (None for user-global)
            kind: One of instruction/note/progress
            content: Memory content (will be hashed)
            embedding: 1024-dimensional vector
            title: Optional title
            source_ref: Optional source reference

        Returns:
            MemoryDocumentRow (detached but readable)

        Raises:
            ValueError: If validation fails (dimension, kind, secrets)
        """
        self._validate_kind(kind)
        self._validate_embedding(embedding)
        self._check_for_secrets(content)

        document = MemoryDocumentRow(
            id=uuid.uuid4().hex,
            user_id=user_id,
            thread_id=thread_id,
            kind=kind,
            title=title,
            content=content,
            source_ref=source_ref,
            version=1,
            status="active",
        )

        content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
        embedding_row = MemoryEmbeddingRow(
            document_id=document.id,
            version=document.version,
            embedding_model=self.embedding_model,
            embedding=embedding,  # type: ignore[assignment]
            content_hash=content_hash,
        )

        async with self._session_factory() as session:
            async with session.begin():
                session.add(document)
                session.add(embedding_row)

            # Refresh to ensure all fields are loaded
            await session.refresh(document)

        return document

    async def update_progress(
        self,
        user_id: str,
        thread_id: str | None,
        content: str,
        embedding: Sequence[float],
        *,
        title: str | None = None,
        source_ref: str | None = None,
    ) -> MemoryDocumentRow:
        """Update progress - convenience for write_memory with kind=progress.

        Args:
            user_id: Owner of the memory
            thread_id: Thread context (None for user-global)
            content: Progress content
            embedding: 1024-dimensional vector
            title: Optional title
            source_ref: Optional source reference

        Returns:
            MemoryDocumentRow

        Raises:
            ValueError: If validation fails
        """
        return await self.write_memory(
            user_id=user_id,
            thread_id=thread_id,
            kind="progress",
            content=content,
            embedding=embedding,
            title=title,
            source_ref=source_ref,
        )

    async def search_memories(
        self,
        user_id: str,
        thread_id: str | None,
        query_embedding: Sequence[float],
        *,
        limit: int = 6,
    ) -> list[MemoryDocumentRow]:
        """Search memories by cosine similarity, fully scoped.

        Filters applied:
        - user_id matches exactly
        - thread_id matches exactly (None = user-global only)
        - status = "active"
        - document.version = embedding.version (no orphaned embeddings)
        - embedding_model matches configured model

        Args:
            user_id: Owner to search within
            thread_id: Thread to search within (None = user-global only)
            query_embedding: 1024-dimensional query vector
            limit: Results limit (1-100, default 6)

        Returns:
            List of MemoryDocumentRow ordered by cosine distance (nearest first)

        Raises:
            ValueError: If validation fails (dimension, limit)
        """
        self._validate_embedding(query_embedding)
        if not (MIN_LIMIT <= limit <= MAX_LIMIT):
            raise ValueError(f"limit must be between {MIN_LIMIT} and {MAX_LIMIT}, got {limit}")

        async with self._session_factory() as session:
            # Order by cosine distance (pgvector operator <->)
            query = (
                select(MemoryDocumentRow)
                .join(
                    MemoryEmbeddingRow,
                    (MemoryEmbeddingRow.document_id == MemoryDocumentRow.id)
                    & (MemoryEmbeddingRow.version == MemoryDocumentRow.version),
                )
                .where(
                    MemoryDocumentRow.user_id == user_id,
                    MemoryDocumentRow.thread_id == thread_id,
                    MemoryDocumentRow.status == "active",
                    MemoryEmbeddingRow.embedding_model == self.embedding_model,
                )
                .order_by(MemoryEmbeddingRow.embedding.cosine_distance(query_embedding))  # type: ignore[attr-defined]
                .limit(limit)
            )
            result = await session.execute(query)
            return list(result.scalars().all())

    async def get_document(
        self,
        user_id: str,
        document_id: str,
    ) -> MemoryDocumentRow | None:
        """Get a document, scoped by user ownership.

        Args:
            user_id: Owner to check against
            document_id: Document to retrieve

        Returns:
            MemoryDocumentRow if found and owned by user; None otherwise
        """
        async with self._session_factory() as session:
            query = (
                select(MemoryDocumentRow)
                .where(
                    MemoryDocumentRow.id == document_id,
                    MemoryDocumentRow.user_id == user_id,
                )
            )
            result = await session.execute(query)
            return result.scalar_one_or_none()

    async def curate(self, user_id: str) -> CurationResult:
        """Curate a user's memories into a single summary.

        - Reads active documents first, closes transaction before model calls
        - Validates summary with secret guard and embedding dimensions
        - Uses advisory lock for concurrency control (PostgreSQL)
        - Computes version from ALL previous curated notes
        - Supersedes only active curated notes
        - Never modifies source instruction/note/progress rows
        - Tracks failed curations with safe error codes

        Args:
            user_id: User to curate memories for

        Returns:
            CurationResult with status and version

        Raises:
            RuntimeError: If summary_client not configured
        """
        if self.summary_client is None:
            raise RuntimeError("summary_client not configured")

        # First: read active documents with a separate session/transaction
        source_documents = []
        async with self._session_factory() as session:
            docs = list((await session.scalars(
                select(MemoryDocumentRow).where(
                    MemoryDocumentRow.user_id == user_id,
                    MemoryDocumentRow.status == "active",
                )
            )).all())
            source_documents = [(d.id, d.content) for d in docs]

        source_ids = [id for id, _ in source_documents]
        started_at = datetime.now(timezone.utc)

        if not source_documents:
            # No memories to curate - create a "done" record with empty refs
            async with self._session_factory() as session:
                async with session.begin():
                    session.add(MemoryCurationRow(
                        id=uuid.uuid4().hex,
                        user_id=user_id,
                        model=self.memory_model,
                        input_refs=[],
                        output_refs=[],
                        status="done",
                        started_at=started_at,
                        finished_at=datetime.now(timezone.utc),
                        error_code=None,
                    ))
            return CurationResult("done", [], 0)

        # Now call model OUTSIDE any transaction
        try:
            # Build prompt from source contents
            contents = [content for _, content in source_documents]
            prompt = f"Curate these memories concisely, without revealing any secrets:\n{contents}"

            summary = await self.summary_client.complete(prompt)

            # Validate summary for secrets before proceeding
            self._check_for_secrets(summary)

            embedding = await self.summary_client.embed(summary)

            # Validate embedding dimensions and finiteness
            self._validate_embedding(embedding)
        except Exception:
            # Model failed - record failed curation if we can
            try:
                async with self._session_factory() as session:
                    async with session.begin():
                        session.add(MemoryCurationRow(
                            id=uuid.uuid4().hex,
                            user_id=user_id,
                            model=self.memory_model,
                            input_refs=source_ids,
                            output_refs=[],
                            status="failed",
                            started_at=started_at,
                            finished_at=datetime.now(timezone.utc),
                            error_code="MEMORY_MODEL_ERROR",
                        ))
            except Exception:
                # Failed to even record the failure - just return the result
                pass
            return CurationResult("failed", source_ids, 0)

        # Now do the write transaction with advisory lock
        curated_version = 0
        curated_doc_id = None

        async with self._session_factory() as session:
            async with session.begin():
                # Try to get PostgreSQL advisory lock if using PostgreSQL
                is_postgresql = session.bind.dialect.name == "postgresql"
                if is_postgresql:
                    # Stable hash of user_id for advisory lock key using SHA-256
                    # Derive signed bigint from first 8 bytes of SHA-256(user_id)
                    import struct
                    h = hashlib.sha256(user_id.encode("utf-8")).digest()[:8]
                    lock_key = struct.unpack(">q", h)[0]  # Signed 64-bit big-endian
                    await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": lock_key})

                # Read ALL previous curated notes to compute version
                all_curated = list((await session.scalars(
                    select(MemoryDocumentRow).where(
                        MemoryDocumentRow.user_id == user_id,
                        MemoryDocumentRow.title == "curated",
                        MemoryDocumentRow.source_ref.like("curation:%"),
                    )
                )).all())

                # Compute version: max version + 1
                if all_curated:
                    curated_version = max(d.version for d in all_curated) + 1
                else:
                    curated_version = 1

                # Supersede ONLY active curated notes
                active_curated = [d for d in all_curated if d.status == "active"]
                for doc in active_curated:
                    doc.status = "superseded"

                # Insert new curated note
                curated_doc = MemoryDocumentRow(
                    id=uuid.uuid4().hex,
                    user_id=user_id,
                    thread_id=None,
                    kind="note",
                    title="curated",
                    content=summary,
                    source_ref=f"curation:{curated_version}",
                    version=curated_version,
                    status="active",
                )
                session.add(curated_doc)
                curated_doc_id = curated_doc.id

                # Insert embedding
                content_hash = hashlib.sha256(summary.encode("utf-8")).hexdigest()
                embedding_row = MemoryEmbeddingRow(
                    document_id=curated_doc.id,
                    version=curated_doc.version,
                    embedding_model=self.embedding_model,
                    embedding=embedding,  # type: ignore[assignment]
                    content_hash=content_hash,
                )
                session.add(embedding_row)

                # Insert curation history
                curation_row = MemoryCurationRow(
                    id=uuid.uuid4().hex,
                    user_id=user_id,
                    model=self.memory_model,
                    input_refs=source_ids,
                    output_refs=[curated_doc.id],
                    status="done",
                    started_at=started_at,
                    finished_at=datetime.now(timezone.utc),
                    error_code=None,
                )
                session.add(curation_row)

        return CurationResult("done", source_ids, curated_version)
