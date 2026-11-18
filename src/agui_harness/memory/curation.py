"""Memory Curation - daily curation with version history.

Provides:
- next_curation_time: compute next 03:00 UTC
- curate_user_memory: Temporal activity (user_id only payload)
- Curation workflow services registry
"""
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from temporalio import activity
from temporalio.exceptions import ApplicationError


@dataclass
class CurationResult:
    """Result of a memory curation attempt."""
    status: str  # done/failed
    source_document_ids: list[str]
    curated_version: int


# Module-level service registry for Temporal activities
_curation_service = None


def configure_curation_service(service) -> None:
    """Configure the curation service for Temporal activities.

    Args:
        service: MemoryService instance
    """
    global _curation_service
    _curation_service = service


def get_curation_service():
    """Get the configured curation service.

    Returns:
        MemoryService instance

    Raises:
        RuntimeError: If service not configured
    """
    if _curation_service is None:
        raise RuntimeError("Curation service not configured")
    return _curation_service


@activity.defn
async def curate_user_memory(user_id: str) -> CurationResult:
    """Temporal activity to curate a user's memory.

    IMPORTANT: Only user_id in payload! No service objects!

    Args:
        user_id: User to curate

    Returns:
        CurationResult when done

    Raises:
        RuntimeError: If service not configured
        ApplicationError: If curation failed (type='MEMORY_MODEL_ERROR')
    """
    service = get_curation_service()
    result = await service.curate(user_id)
    if result.status != "done":
        # Raise ApplicationError so Temporal applies exponential retry
        raise ApplicationError(
            "Curation failed",
            type="MEMORY_MODEL_ERROR",
            non_retryable=False,
        )
    return result


def next_curation_time(now: datetime) -> datetime:
    """Compute next 03:00 UTC curation time.

    Args:
        now: Timezone-aware UTC datetime

    Returns:
        Next 03:00 UTC, with zero seconds/microseconds

    Raises:
        ValueError: If input is not timezone-aware UTC
    """
    if now.tzinfo is None or now.tzinfo.utcoffset(now) != timedelta(0):
        raise ValueError("now must be timezone-aware UTC")

    candidate = now.replace(hour=3, minute=0, second=0, microsecond=0)
    if now >= candidate:
        candidate += timedelta(days=1)
    return candidate
