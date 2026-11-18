"""Memory package - durable memory with pgvector retrieval.

Public API:
- MemoryService: Main service class
- next_curation_time: Compute next 03:00 UTC
- curate_user_memory: Temporal activity
- configure_curation_service: Service registry
- CurationResult: Result dataclass
- SummaryClient: Protocol
- LiteLLMSummaryClient: Production client
- FakeSummaryClient: Test client
"""
from agui_harness.memory.service import MemoryService
from agui_harness.memory.curation import (
    next_curation_time,
    curate_user_memory,
    configure_curation_service,
    get_curation_service,
    CurationResult,
)
from agui_harness.memory.client import (
    SummaryClient,
    LiteLLMSummaryClient,
    FakeSummaryClient,
)

__all__ = [
    "MemoryService",
    "next_curation_time",
    "curate_user_memory",
    "configure_curation_service",
    "get_curation_service",
    "CurationResult",
    "SummaryClient",
    "LiteLLMSummaryClient",
    "FakeSummaryClient",
]
