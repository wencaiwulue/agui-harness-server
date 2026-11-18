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
from typing import Any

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

# Lazy imports (PEP-562)
_lazy_imports = {
    "MemoryService": ("agui_harness.memory.service", "MemoryService"),
    "next_curation_time": ("agui_harness.memory.curation", "next_curation_time"),
    "curate_user_memory": ("agui_harness.memory.curation", "curate_user_memory"),
    "configure_curation_service": ("agui_harness.memory.curation", "configure_curation_service"),
    "get_curation_service": ("agui_harness.memory.curation", "get_curation_service"),
    "CurationResult": ("agui_harness.memory.curation", "CurationResult"),
    "SummaryClient": ("agui_harness.memory.client", "SummaryClient"),
    "LiteLLMSummaryClient": ("agui_harness.memory.client", "LiteLLMSummaryClient"),
    "FakeSummaryClient": ("agui_harness.memory.client", "FakeSummaryClient"),
}

def __getattr__(name: str) -> Any:
    if name in _lazy_imports:
        module_name, attr_name = _lazy_imports[name]
        import importlib
        module = importlib.import_module(module_name)
        return getattr(module, attr_name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
