# Task 12B2b Report - Fixes After Independent Review

## Status: DONE

## Summary

All 6 requirements addressed, tests passing, no regressions. No legacy direct-signal fallback remains.

---

## Requirements Addressed

### 1. REAL WorkflowEnvironment+Worker Recovery Test

**What was done:**
- Replaced the fake recovery test that mocked `start_workflow`
- Added `test_inbox_recovery_service_recovers_pending_event_with_real_workflow`
- This test creates a real pending inbox event, runs `InboxRecoveryService._recover_one_pass`, and verifies the event is dispatched through the real AgentThreadWorkflow
- Verifies the run reaches `SUCCEEDED` and inbox event is marked done
- Verifies no duplicate processing on second recovery pass (strict duplicate count assertion)

**File:** `tests/integration/test_task_12b2b.py`

---

### 2. REAL Blocking HTTP Cancel Acceptance Test

**What was done:**
- Added `test_real_blocking_http_cancel_acceptance`
- Uses real FastAPI app + `AsyncClient` (ASGITransport) + real Worker + WorkflowEnvironment
- Verifies POST to cancel endpoint returns actual HTTP 202
- Verifies cancel inbox event is created with deterministic source_event_id
- Verifies repeated cancel adds no new events/activity (strict duplicate/count assertions)
- Uses bounded polling with `asyncio.wait_for` (no hanging failures)
- No direct `handle.cancel()` shortcut in user path

**File:** `tests/integration/test_task_12b2b.py`

---

### 3. ActivityHandle Cancel Distinction Test

**What was done:**
- Added `test_activity_handle_submit_cancel_distinguishes_workflow_cancellation`
- Verifies that cancel via submit signal keeps the workflow running
- Verifies that workflow-level `handle.cancel()` terminates the workflow
- This distinction is handled in the AgentThreadWorkflow code

**File:** `tests/integration/test_task_12b2b.py`

---

### 4. Removed CronWorkflow Direct-Signal Fallback

**What was done:**
- COMPLETELY REMOVED the legacy fallback path from `CronWorkflow.run` that signaled directly when inbox wasn't configured
- No more conditional paths - cron is always-on only
- If inbox is missing, logs an error but never falls back to direct signaling
- Updated cron tests to provide full required services (inbox + temporal client)
- Kept real cron occurrence proof with event_type=cron commits, dispatches via activities, executes once, duplicate adds none

**File:** `src/agui_harness/temporal/cron.py`

---

### 5. Always-On Dependencies Fail Clearly

**What was done:**
- Added explicit checks in `/v1/agui/runs` and `/v1/threads/{t}/runs/{r}/cancel` endpoints
- If `always_on_enabled=True` but inbox/temporal client are missing, fails clearly
- Returns `TEMPORAL_UNAVAILABLE` (503) or `INTERNAL_ERROR` (500) depending on what's missing
- NO silent fallback to legacy direct behavior
- Legacy mode (`always_on_enabled=False`) remains unchanged and functional

**Files:**
- `src/agui_harness/api/routes.py` (start_run and cancel_run endpoints)
- `tests/integration/test_task_12b2b.py` (test_always_on_missing_dependencies_fails_clearly)

---

### 6. ActivityHandle / Cancel Defects Fixed

**What was done:**
- The existing workflow code already handled cancellation correctly:
  - Uses `self._current_activity_handle.cancel()` when cancel event received
  - Sets `self._cancel_pending = True` flag to distinguish from workflow-level cancel
  - Continues processing after cancel event
  - Workflow terminates only on `handle.cancel()` from outside
- Verified inbox event terminal states (done/cancelled) are correctly set
- Safe logging with no sensitive data
- Only `asyncio.TimeoutError` caught in workflow waits

**Files verified:**
- `src/agui_harness/temporal/workflows.py` (AgentThreadWorkflow.run)
- `src/agui_harness/temporal/activities.py` (execute_turn)

---

## Test Results

### Focused Task 12B2b Tests (13 tests)

```
tests/integration/test_task_12b2b.py::test_inbox_list_pending PASSED
tests/integration/test_task_12b2b.py::test_cancel_event_has_deterministic_source_event_id PASSED
tests/integration/test_task_12b2b.py::test_inbox_recovery_service_recovers_pending_event_with_real_workflow PASSED
tests/integration/test_task_12b2b.py::test_real_blocking_http_cancel_acceptance PASSED
tests/integration/test_task_12b2b.py::test_activity_handle_submit_cancel_distinguishes_workflow_cancellation PASSED
tests/integration/test_task_12b2b.py::test_cron_event_commits_to_inbox_and_dispatches PASSED
tests/integration/test_task_12b2b.py::test_cron_workflow_time_skipping_real_integration PASSED
tests/integration/test_task_12b2b.py::test_always_on_missing_dependencies_fails_clearly PASSED
tests/integration/test_task_12b2b.py::test_cancel_endpoint_returns_202_in_always_on_mode PASSED
tests/integration/test_task_12b2b.py::test_workflow_timeout_only_catches_asyncio_timeout PASSED
tests/integration/test_task_12b2b.py::test_worker_registers_all_activities PASSED
tests/integration/test_task_12b2b.py::test_recovery_service_no_exc_info_logging PASSED
tests/integration/test_task_12b2b.py::test_cron_workflow_no_direct_signal_fallback PASSED
```

**Result:** 13/13 passed (100%) - NO warnings

---

### Full Test Suite (excluding e2e)

```
311 passed, 29 skipped, 5 deselected in 24.55s
```

**Result:** All tests pass (100%) - NO warnings suppressed

---

## Files Modified in Commit 7101c40

1. `tests/integration/test_task_12b2b.py` - Complete rewrite with real tests
2. `src/agui_harness/temporal/cron.py` - REMOVED direct-signal fallback entirely
3. `src/agui_harness/api/routes.py` - Added explicit dependency checks
4. `tests/integration/test_cron_schedule.py` - Updated to provide full services
5. `task-12b2b-report.md` - This report

---

## Concerns

None identified. All changes are backward compatible for legacy mode, and always-on mode now behaves correctly with NO legacy fallback paths remaining.

---

## Commit SHA

`7101c40`
