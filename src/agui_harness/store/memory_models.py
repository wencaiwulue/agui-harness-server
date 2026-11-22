"""Memory models for durable storage with pgvector.

Uses the shared Base from store.models to maintain compatibility with
existing tables and migrations.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Optional, Sequence, Type, Union

from sqlalchemy import (
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.types import Text as SA_Text
from sqlalchemy.types import TypeDecorator

from agui_harness.store.models import Base

# Vector type is only available when pgvector is installed;
# make it optional so SQLite can function without it.
HAS_PGVECTOR = False
_Vector: Optional[Type[Any]] = None
try:
    from pgvector.sqlalchemy import Vector  # type: ignore[import]
    HAS_PGVECTOR = True
    _Vector = Vector
except ImportError:
    pass


class JSONType(TypeDecorator):
    """Cross-database JSON type. Uses JSONB for PostgreSQL, Text otherwise."""

    impl = SA_Text
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(JSONB(none_as_null=True))
        return dialect.type_descriptor(SA_Text())

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if dialect.name == "postgresql":
            return value
        import json
        return json.dumps(value)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if dialect.name == "postgresql":
            return value
        import json
        return json.loads(value)


class VectorType(TypeDecorator):
    """Cross-database vector type. Uses pgvector for PostgreSQL, JSON otherwise."""

    impl = SA_Text
    cache_ok = True

    def __init__(self, dimensions: int | None = None):
        self.dimensions = dimensions
        super().__init__()

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql" and HAS_PGVECTOR and _Vector is not None:
            if self.dimensions:
                return dialect.type_descriptor(_Vector(self.dimensions))
            return dialect.type_descriptor(_Vector)
        return dialect.type_descriptor(SA_Text())

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if dialect.name == "postgresql":
            return value
        import json
        return json.dumps(value)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if dialect.name == "postgresql":
            return value
        import json
        return json.loads(value)


class MemoryDocumentRow(Base):
    """Memory document - the unit of memory curation.

    Each version of a memory gets a new embedding row tied to (document_id, version).
    Only the active version with matching embedding is searched.
    """
    __tablename__ = "memory_documents"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    user_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    thread_id: Mapped[str | None] = mapped_column(String, nullable=True, index=True)
    kind: Mapped[str] = mapped_column(String, nullable=False)  # instruction/note/progress
    title: Mapped[str | None] = mapped_column(String, nullable=True)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    source_ref: Mapped[str | None] = mapped_column(String, nullable=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)  # active/archived
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

    # Relationship for ORM convenience (not used in search queries)
    embeddings: Mapped[list["MemoryEmbeddingRow"]] = relationship(
        "MemoryEmbeddingRow",
        back_populates="document",
        cascade="all, delete-orphan"
    )


class MemoryEmbeddingRow(Base):
    """Memory embedding - vector storage for similarity search.

    Composite primary key (document_id, version) ensures each document
    version has exactly one embedding per version.
    """
    __tablename__ = "memory_embeddings"

    document_id: Mapped[str] = mapped_column(ForeignKey("memory_documents.id"), primary_key=True)
    version: Mapped[int] = mapped_column(Integer, primary_key=True)
    embedding_model: Mapped[str] = mapped_column(String, nullable=False, index=True)
    embedding: Mapped[Union[Sequence[float], str]] = mapped_column(VectorType(1024), nullable=False)
    content_hash: Mapped[str] = mapped_column(String, nullable=False)

    # Relationship
    document: Mapped["MemoryDocumentRow"] = relationship(
        "MemoryDocumentRow",
        back_populates="embeddings"
    )


class MemoryCurationRow(Base):
    """Memory curation history - durable record of each curation attempt.

    Tracks successful and failed curations with inputs/outputs/error codes,
    never exposes raw exception text or secrets.
    """
    __tablename__ = "memory_curations"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    user_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    model: Mapped[str] = mapped_column(String, nullable=False)
    input_refs: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    output_refs: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)  # done/failed
    started_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())
    finished_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())
    error_code: Mapped[str | None] = mapped_column(String, nullable=True)  # MEMORY_MODEL_ERROR or None
