"""Memory models for durable storage with pgvector.

Uses the shared Base from store.models to maintain compatibility with
existing tables and migrations.
"""
from __future__ import annotations

from sqlalchemy import (
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.orm import relationship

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
    embedding = Column(Vector(1024) if HAS_PGVECTOR and Vector is not None else Text, nullable=False)  # type: ignore[assignment]
    content_hash = Column(String, nullable=False)

    # Relationship
    document = relationship("MemoryDocumentRow", back_populates="embeddings")
