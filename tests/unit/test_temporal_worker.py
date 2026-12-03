"""Unit tests for Temporal worker and curation discovery (Task 12A).

Covers:
- registered_workflows returns exactly the three required workflows
- registered_activities returns exactly execute_turn and curate_user_memory
- ensure_daily_curation idempotency with WorkflowAlreadyStartedError
- ensure_daily_curation workflow ID format (no colons)
- Discovery of user IDs from threads and memory_documents
- Discovery dedupes user IDs across both sources
- main function guards (always_on_enabled, PostgreSQL requirement)
- main function service configuration
"""
import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


def test_registered_workflows_returns_exact_set():
    """registered_workflows returns AgentThreadWorkflow, CronWorkflow, MemoryCurationWorkflow only."""
    from agui_harness.temporal.cron import CronWorkflow
    from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow
    from agui_harness.temporal.worker import registered_workflows
    from agui_harness.temporal.workflows import AgentThreadWorkflow

    workflows = registered_workflows()
    workflow_set = set(workflows)

    assert len(workflows) == 3
    assert AgentThreadWorkflow in workflow_set
    assert CronWorkflow in workflow_set
    assert MemoryCurationWorkflow in workflow_set


def test_registered_activities_returns_exact_set():
    """registered_activities returns execute_turn, curate_user_memory, publish_cron_event, and dispatch_cron_event."""
    from agui_harness.memory.curation import curate_user_memory
    from agui_harness.temporal.activities import (
        dispatch_cron_event,
        execute_turn,
        publish_cron_event,
    )
    from agui_harness.temporal.worker import registered_activities

    activities = registered_activities()
    activity_set = set(activities)

    assert len(activities) == 4
    assert execute_turn in activity_set
    assert curate_user_memory in activity_set
    assert publish_cron_event in activity_set
    assert dispatch_cron_event in activity_set


def test_memory_curation_workflow_id_format():
    """Workflow ID follows pattern with no colons and deterministic for user."""
    from agui_harness.temporal.worker import _memory_curation_workflow_id

    # No colons allowed
    workflow_id = _memory_curation_workflow_id("alice")
    assert ":" not in workflow_id
    assert "memory-curation" in workflow_id
    assert "alice" in workflow_id

    # Deterministic for same user
    workflow_id2 = _memory_curation_workflow_id("alice")
    assert workflow_id == workflow_id2

    # Different for different users
    workflow_id3 = _memory_curation_workflow_id("bob")
    assert workflow_id != workflow_id3

    # User ID with colons raises
    with pytest.raises(ValueError, match="user_id"):
        _memory_curation_workflow_id("alice:colon")


@pytest.mark.asyncio
async def test_ensure_daily_curation_starts_workflow():
    """ensure_daily_curation starts MemoryCurationWorkflow with correct ID and args."""
    from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow
    from agui_harness.temporal.worker import ensure_daily_curation

    mock_client = MagicMock()
    mock_client.start_workflow = AsyncMock()

    await ensure_daily_curation(mock_client, "alice", "test-queue")

    mock_client.start_workflow.assert_called_once()
    call_args = mock_client.start_workflow.call_args

    # Verify args
    assert call_args[0][0] == MemoryCurationWorkflow.run
    assert call_args[0][1] == "alice"

    # Verify kwargs
    assert call_args[1]["task_queue"] == "test-queue"
    assert "id" in call_args[1]
    assert "memory-curation" in call_args[1]["id"]
    assert "alice" in call_args[1]["id"]


@pytest.mark.asyncio
async def test_ensure_daily_curation_skips_already_started():
    """ensure_daily_curation catches WorkflowAlreadyStartedError and does nothing."""
    from temporalio.exceptions import WorkflowAlreadyStartedError

    from agui_harness.temporal.worker import ensure_daily_curation

    mock_client = MagicMock()
    # Create proper exception instance with required args
    mock_client.start_workflow = AsyncMock(
        side_effect=WorkflowAlreadyStartedError("wf-id", "wf-type")
    )

    # Should not raise
    await ensure_daily_curation(mock_client, "alice", "test-queue")
    mock_client.start_workflow.assert_called_once()


@pytest.mark.asyncio
async def test_discover_user_ids_from_threads_only():
    """discover_user_ids finds distinct user_ids from threads table."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from agui_harness.temporal.worker import _discover_user_ids

    # Create mock session with thread rows
    mock_session = AsyncMock(spec=AsyncSession)

    # Mock scalar result for both queries (threads and memory_documents)
    call_count = [0]

    async def mock_scalars(query):
        mock_result = MagicMock()
        mock_result.unique.return_value = mock_result
        if call_count[0] == 0:
            # First query (threads)
            mock_result.all.return_value = ["alice", "bob", "charlie"]
        else:
            # Second query (memory_documents)
            mock_result.all.return_value = []
        call_count[0] += 1
        return mock_result

    mock_session.scalars = mock_scalars

    user_ids = await _discover_user_ids(mock_session)

    assert set(user_ids) == {"alice", "bob", "charlie"}


@pytest.mark.asyncio
async def test_discover_user_ids_from_memory_documents_only():
    """discover_user_ids finds distinct user_ids from memory_documents table."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from agui_harness.temporal.worker import _discover_user_ids

    # Create mock session
    mock_session = AsyncMock(spec=AsyncSession)

    # Mock scalar result - combine both queries
    call_count = [0]

    async def mock_scalars(query):
        mock_result = MagicMock()
        mock_result.unique.return_value = mock_result
        if call_count[0] == 0:
            # First query (threads) returns empty
            mock_result.all.return_value = []
        else:
            # Second query (memory_documents) returns users
            mock_result.all.return_value = ["alice", "david"]
        call_count[0] += 1
        return mock_result

    mock_session.scalars = mock_scalars

    user_ids = await _discover_user_ids(mock_session)

    # Should have users from memory_documents only
    assert set(user_ids) == {"alice", "david"}


@pytest.mark.asyncio
async def test_discover_user_ids_deduplicates_across_sources():
    """discover_user_ids deduplicates users found in both threads and memory_documents."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from agui_harness.temporal.worker import _discover_user_ids

    # Create mock session
    mock_session = AsyncMock(spec=AsyncSession)

    # Track call order
    call_count = [0]

    async def mock_scalars(query):
        mock_result = MagicMock()
        mock_result.unique.return_value = mock_result
        if call_count[0] == 0:
            # First call (threads)
            mock_result.all.return_value = ["alice", "bob"]
        else:
            # Second call (memory_documents)
            mock_result.all.return_value = ["bob", "charlie"]
        call_count[0] += 1
        return mock_result

    mock_session.scalars = mock_scalars

    user_ids = await _discover_user_ids(mock_session)

    # Should have deduplicated
    assert set(user_ids) == {"alice", "bob", "charlie"}
    assert len(user_ids) == 3


@pytest.mark.asyncio
async def test_discover_user_ids_handles_database_failure_gracefully():
    """_discover_user_ids logs safely and returns empty list on DB failure."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from agui_harness.temporal.worker import _discover_user_ids

    # Create mock session that raises
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.scalars = AsyncMock(side_effect=RuntimeError("DB connection failed"))

    # Should not raise
    user_ids = await _discover_user_ids(mock_session)

    assert user_ids == []


@pytest.mark.asyncio
async def test_main_requires_always_on_enabled():
    """main raises ValueError when always_on_enabled is False."""
    from agui_harness.config import Settings
    from agui_harness.temporal.worker import main

    settings = Settings(always_on_enabled=False)

    with pytest.raises(ValueError, match="always_on_enabled"):
        await main(settings)


@pytest.mark.asyncio
async def test_main_requires_postgresql_database():
    """main raises ValueError when database_url is not PostgreSQL."""
    from agui_harness.config import Settings
    from agui_harness.temporal.worker import main

    settings = Settings(
        always_on_enabled=True,
        database_url="sqlite+aiosqlite:///test.db"
    )

    with pytest.raises(ValueError, match="PostgreSQL"):
        await main(settings)


@pytest.mark.asyncio
async def test_main_validates_settings():
    """main raises clear errors with safe messages (no secrets)."""
    from agui_harness.config import Settings
    from agui_harness.temporal.worker import main

    # SQLite not allowed
    settings = Settings(
        always_on_enabled=True,
        database_url="sqlite+aiosqlite:///test.db",
        litellm_master_key="secret-key-should-not-appear"
    )

    with pytest.raises(ValueError) as exc_info:
        await main(settings)

    error_msg = str(exc_info.value)
    assert "PostgreSQL" in error_msg
    assert "secret-key-should-not-appear" not in error_msg


def test_discovery_interval_default():
    """Discovery loop has sensible default interval."""
    from agui_harness.temporal.worker import DEFAULT_DISCOVERY_INTERVAL

    assert DEFAULT_DISCOVERY_INTERVAL > 0
    # Reasonable default (30 seconds)
    assert DEFAULT_DISCOVERY_INTERVAL == 30


@pytest.mark.asyncio
async def test_main_correctly_wires_memory_service():
    """main constructs MemoryService with configured settings including non-default models."""
    from agui_harness.config import Settings
    from agui_harness.temporal.worker import main

    # Use non-default model names to verify they're passed through
    settings = Settings(
        always_on_enabled=True,
        database_url="postgresql+psycopg://user:pass@localhost/db",
        litellm_base_url="http://litellm:4000",
        litellm_master_key="test-key",
        embedding_model="text-embedding-v4-custom",
        embedding_dimensions=1024,
        memory_model="claude-3-opus-custom",
    )

    # Track both MemoryService and LiteLLMSummaryClient constructor calls
    memory_service_calls = []
    litellm_client_calls = []

    def mock_memory_service(*args, **kwargs):
        memory_service_calls.append((args, kwargs))
        instance = MagicMock()
        instance.migrate = AsyncMock()
        instance.close = AsyncMock()
        instance.engine = MagicMock()
        return instance

    def mock_litellm_client(*args, **kwargs):
        litellm_client_calls.append((args, kwargs))
        return MagicMock()

    # Patch everything to avoid real connections
    with patch("agui_harness.temporal.worker.build_services") as mock_build, \
         patch("agui_harness.temporal.worker.MemoryService", side_effect=mock_memory_service), \
         patch("agui_harness.temporal.worker.LiteLLMSummaryClient", side_effect=mock_litellm_client), \
         patch("agui_harness.temporal.worker.configure_services") as mock_configure, \
         patch("agui_harness.temporal.worker.configure_curation_service"), \
         patch("agui_harness.temporal.worker.Client") as mock_client_class, \
         patch("agui_harness.temporal.worker.Worker") as mock_worker_class, \
         patch("agui_harness.temporal.worker._discovery_loop"):

        # Setup mocks
        mock_runs = MagicMock()
        mock_runs.store.migrate = AsyncMock()
        mock_runs.store.close = AsyncMock()
        mock_runs.execution.migrate = AsyncMock()
        mock_approvals = MagicMock()
        mock_build.return_value = (mock_runs, mock_approvals, MagicMock())

        mock_client = MagicMock()
        mock_client_class.connect = AsyncMock(return_value=mock_client)

        # Make worker.run raise CancelledError to exit
        async def mock_worker_run():
            raise asyncio.CancelledError()

        mock_worker = MagicMock()
        mock_worker.run = mock_worker_run
        mock_worker_class.return_value = mock_worker

        # Run main - should exit due to CancelledError
        try:
            await main(settings)
        except asyncio.CancelledError:
            pass

        # Verify LiteLLMSummaryClient was constructed with correct settings
        assert len(litellm_client_calls) == 1
        litellm_kwargs = litellm_client_calls[0][1]
        assert litellm_kwargs["base_url"] == settings.litellm_base_url
        assert litellm_kwargs["api_key"] == settings.litellm_master_key
        assert litellm_kwargs["completion_model"] == settings.memory_model
        assert litellm_kwargs["embedding_model"] == settings.embedding_model

        # Verify MemoryService was constructed with correct settings
        assert len(memory_service_calls) == 1
        call_kwargs = memory_service_calls[0][1]
        assert call_kwargs["url"] == settings.database_url
        assert call_kwargs["embedding_model"] == settings.embedding_model
        assert call_kwargs["dimensions"] == settings.embedding_dimensions
        assert call_kwargs["memory_model"] == settings.memory_model
        # Verify the summary_client is the mock we created
        assert call_kwargs["summary_client"] is not None

        # Verify store migration was called
        assert mock_runs.store.migrate.called
        assert mock_runs.execution.migrate.called

        # Verify services were configured (now with inbox as 3rd parameter)
        assert mock_configure.called
        call_args = mock_configure.call_args
        assert call_args[0][0] == mock_runs
        assert call_args[0][1] == mock_approvals


@pytest.mark.asyncio
async def test_discover_user_ids_with_real_sqlite():
    """_discover_user_ids works with real SQLite rows (no pgvector required)."""
    from agui_harness.memory.client import FakeSummaryClient
    from agui_harness.memory.service import MemoryService
    from agui_harness.store.memory_models import MemoryDocumentRow
    from agui_harness.store.models import ThreadRow
    from agui_harness.temporal.worker import _discover_user_ids

    # Create MemoryService which creates all tables including memory_documents
    service = MemoryService(
        "sqlite+aiosqlite:///:memory:",
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=FakeSummaryClient(),
    )
    await service.migrate()

    # Insert test data
    from sqlalchemy.ext.asyncio import AsyncSession

    async with AsyncSession(service.engine) as session, session.begin():
        # Add threads
        session.add(ThreadRow(
            id="thread-1", user_id="alice", workspace_id="default",
            engine="claude_code", model=None
        ))
        session.add(ThreadRow(
            id="thread-2", user_id="bob", workspace_id="default",
            engine="claude_code", model=None
        ))
        # Add memory documents
        session.add(MemoryDocumentRow(
            id="mem-1", user_id="bob", thread_id=None, kind="note",
            title=None, content="test", source_ref=None, version=1, status="active"
        ))
        session.add(MemoryDocumentRow(
            id="mem-2", user_id="charlie", thread_id=None, kind="note",
            title=None, content="test", source_ref=None, version=1, status="active"
        ))

    # Test discovery
    async with AsyncSession(service.engine) as session:
        user_ids = await _discover_user_ids(session)

    # Should have all users deduped
    assert set(user_ids) == {"alice", "bob", "charlie"}

    await service.close()


@pytest.mark.asyncio
async def test_discovery_loop_continues_after_failure():
    """Discovery loop continues running after a discovery failure."""
    from agui_harness.temporal.worker import _discovery_loop

    # Track how many times _discover_user_ids is called
    discover_call_count = [0]
    discovery_failed = [False]
    ensure_called = [False]

    async def mock_discover_user_ids(session):
        discover_call_count[0] += 1
        if discover_call_count[0] == 1:
            # First call fails
            discovery_failed[0] = True
            raise RuntimeError("DB transient failure")
        # Subsequent calls succeed
        return ["alice"]

    # Mock engine and session
    mock_engine = MagicMock()
    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    # Mock Temporal client to track ensure_daily_curation calls
    mock_client = MagicMock()

    async def mock_ensure(client, user_id, queue):
        ensure_called[0] = True

    # Event that gets set when ensure_daily_curation is called
    stop_event = asyncio.Event()

    # Patch our mock functions
    with patch("agui_harness.temporal.worker.AsyncSession", return_value=mock_session), \
         patch("agui_harness.temporal.worker._discover_user_ids", side_effect=mock_discover_user_ids), \
         patch("agui_harness.temporal.worker.ensure_daily_curation", side_effect=mock_ensure):

        # Run discovery loop in a separate task so we can stop it
        loop_task = asyncio.create_task(
            _discovery_loop(
                mock_engine,
                mock_client,
                "test-queue",
                interval_seconds=0.001,
                stop_event=stop_event,
            )
        )

        # Wait until ensure is called or timeout
        try:
            await asyncio.wait_for(asyncio.to_thread(lambda: None), timeout=0.1)
            while not ensure_called[0]:
                await asyncio.sleep(0.001)
        finally:
            stop_event.set()
            await loop_task

    # Verify: failed once, continued, succeeded later
    assert discovery_failed[0]  # First call failed
    assert discover_call_count[0] >= 2  # At least two discovery attempts
    assert ensure_called[0]  # ensure_daily_curation eventually called
