"""Memory models for durable storage with pgvector.

Uses the shared Base from store.models to maintain compatibility with
existing tables and migrations.
"""
from __future__ import annotations

from sqlalchemy import (
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import relationship
from sqlalchemy.types import Text as SA_Text
from sqlalchemy.types import TypeDecorator

from agui_harness.store.models import Base

# Vector type is only available when pgvector is installed;
# make it optional so SQLite can function without it.
try:
    from pgvector.sqlalchemy import Vector
    HAS_PGVECTOR = True
except ImportError:
    # Define a placeholder for type checking/importability
    Vector = None
    HAS_PGVECTOR = False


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
        if dialect.name == "postgresql" and HAS_PGVECTOR and Vector is not None:
            if self.dimensions:
                return dialect.type_descriptor(Vector(self.dimensions))
            return dialect.type_descriptor(Vector)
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

    id = Column(String, primary_key=True)
    user_id = Column(String, nullable=False, index=True)
    thread_id = Column(String, nullable=True, index=True)
    kind = Column(String, nullable=False)  # instruction/note/progress
    title = Column(String, nullable=True)
    content = Column(Text, nullable=False)
    source_ref = Column(String, nullable=True)
    version = Column(Integer, nullable=False)
    status = Column(String, nullable=False)  # active/archived
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

    # Relationship for ORM convenience (not used in search queries)
    embeddings = relationship("MemoryEmbeddingRow", back_populates="document", cascade="all, delete-orphan")


class MemoryEmbeddingRow(Base):
    """Memory embedding - vector storage for similarity search.

    Composite primary key (document_id, version) ensures each document
    version has exactly one embedding per version.
    """
    __tablename__ = "memory_embeddings"

    document_id = Column(String, ForeignKey("memory_documents.id"), primary_key=True)
    version = Column(Integer, primary_key=True)
    embedding_model = Column(String, nullable=False, index=True)
    embedding = Column(VectorType(1024), nullable=False)  # type: ignore[assignment]
    content_hash = Column(String, nullable=False)

    # Relationship
    document = relationship("MemoryDocumentRow", back_populates="embeddings")


class MemoryCurationRow(Base):
    """Memory curation history - durable record of each curation attempt.

    Tracks successful and failed curations with inputs/outputs/error codes,
    never exposes raw exception text or secrets.
    """
    __tablename__ = "memory_curations"

    id = Column(String, primary_key=True)
    user_id = Column(String, nullable=False, index=True)
    model = Column(String, nullable=False)
    input_refs = Column(JSONType, nullable=False)
    output_refs = Column(JSONType, nullable=False)
    status = Column(String, nullable=False)  # done/failed
    started_at = Column(DateTime, nullable=False, server_default=func.now())
    finished_at = Column(DateTime, nullable=False, server_default=func.now())
    error_code = Column(String, nullable=True)  # MEMORY_MODEL_ERROR or None
