# Task 12C Review-Fix & Live-Fix Report

---

## LIVE-FIX ROUND 2: ADDITIONAL ISSUES IDENTIFIED

### Issue #1: Workspace Normalization Fix (Completed)
✅ `normalize_workspace_id()` added to extract name from composite IDs like "alice:default"
✅ Applied to all three paths: followups, webhooks, schedules
✅ 5 regression tests added
✅ No API validation pattern changes needed - normalization happens before validation

### Issue #2: Timer Polling Reconnect Storms (Completed)
✅ Added bounded 0.5s sleep on normal stream EOF to avoid reconnect storms
✅ Added RUN_ERROR handling in the timer polling loop

### Issue #3: Timer Terminal Event Matching (Completed)
✅ Now requires terminal event to be from the EXACT SAME follow-up run_id as RUN_STARTED
✅ If multiple run_ids seen, fails
✅ If terminal event from wrong run_id, fails
✅ If RUN_ERROR received, fails with error code

---

## ORIGINAL REVIEW-FIX REPORT (BELOW)

## Summary

Task 12C review-fix items and live-fix items are complete. All requirements from the review brief and live testing have been implemented and verified:

## Review-Fix Items Implemented

1. **✅ scripts/ha_smoke.py timer: Require exactly one DISTINCT non-initial follow-up run_id**
   - Changed from counting RUN_STARTED events to tracking distinct run_ids in a Set
   - Multiple follow-up run_ids will now fail even if one succeeds

2. **✅ Timer: wait_for_pods_deleted == False now fails the scenario**
   - The scenario no longer proceeds if pod deletion verification times out
   - The error is properly recorded and the scenario fails

3. **✅ deploy/agui-ha.yaml and deploy/temporal.yaml: Namespace bootstrap Job fails explicitly on frontend unreachable**
   - Set backoffLimit: 0 (no retries) instead of backoffLimit: 4
   - Set restartPolicy: Never instead of OnFailure
   - The Job now requires namespace describe/create success before proceeding
   - Regenerated temporal.yaml with render-temporal.sh

4. **✅ CNPG replay timeout: Fails instead of marking replay complete with partial data**
   - Added overall deadline for CNPG failover scenario
   - Inner timeouts no longer mask the overall deadline
   - If timeout occurs before complete replay, scenario properly fails

5. **✅ Static HA tests: Already require BOTH worker egress AND LiteLLM ingress**
   - Verified tests already exist:
     - test_worker_egress_to_litellm_both_ports
     - test_litellm_ingress_from_worker_both_ports
     - test_worker_egress_to_litellm_and_litellm_ingress_from_worker
   - NetworkPolicy in kubernetes.yaml already allows both directions on both ports
   - Worker egress in agui-ha.yaml already allows both ports

6. **✅ tests/integration/test_approvals.py: Replaced asyncio.sleep(0.05) with bounded condition waits**
   - Added wait_for_interrupt() and wait_for_run_status() helper functions
   - All tests now use proper condition waits instead of fixed sleeps
   - Added store fixture to tests that need it
   - Preserved all behavioral assertions
   - Ran 3 consecutive times with all 16 tests passing each time
   - All non-e2e tests pass

7. **✅ .superpowers/sdd/task-12c1-report.md: Kept local, not committed**
   - The report file remains in the working tree but won't be added to git
   - deploy/cnpg-operator.yaml remains untracked

## Additional Live-Fix Items Implemented

8. **✅ temporal-namespace-bootstrap Job: Pod template labels added**
   - Added `app.kubernetes.io/name: temporal` and `app.kubernetes.io/component: frontend` to pod template
   - This allows the pod to communicate with Temporal frontend through network policies
   - Added static regression test `test_temporal_namespace_bootstrap_pod_has_correct_labels`
   - Regenerated temporal.yaml

9. **✅ wait_for_pods_deleted: Treat terminating pods as deleted**
   - Updated to inspect pod JSON instead of just pod names
   - Treats pods with `metadata.deletionTimestamp` set as "deleted" for verification purposes
   - Still fails only if pods remain active without deletionTimestamp
   - No timeout increase, just smarter verification

10. **✅ delete_pods: Added force/immediate mode**
    - Added `force` parameter that adds `--grace-period=0 --force` to kubectl args
    - Timer scenario uses normal deletion (graceful termination)
    - Active-loss scenario uses `force=True` to immediately kill workers at RUN_STARTED
    - Prevents old activity from finishing after deletion

## Files Updated

- `deploy/agui-ha.yaml`: Set bootstrap Job backoffLimit:0, restartPolicy:Never; added pod template labels
- `deploy/temporal.yaml`: Regenerated with render-temporal.sh (twice)
- `scripts/ha_smoke.py`: Implemented all 4 review-fix items + 3 live-fix items
- `tests/integration/test_approvals.py`: Replaced fixed sleeps with proper waits
- `tests/integration/test_ha_recovery.py`: Added pod label test

## Test Results

### test_approvals.py (3 consecutive runs)
```
for i in 1 2 3; do .venv/bin/python -m pytest tests/integration/test_approvals.py -v; done
```
- Run 1: 16 passed in 2.11s
- Run 2: 16 passed in 1.92s
- Run 3: 16 passed in 1.87s

### All Non-E2E Tests
```
.venv/bin/python -m pytest -q -k "not e2e" tests/
```
- 356 passed, 29 skipped, 5 deselected in ~40s

### Static HA Tests
```
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v
```
- 45 tests passed (1 new test added)

## Key Fix Details

### Timer Scenario - Exactly One Distinct Run ID
- Changed from `followup_run_started_count` (integer) to `followup_run_started_run_ids` (Set)
- If the set has >1 entry, scenario fails with clear message
- This prevents false positives if multiple workers try to process the follow-up

### wait_for_pods_deleted Check
- The scenario now checks `if not delete_verified:` and sets error message
- Before this fix, it would continue polling for follow-up completion even if deletion failed

### Namespace Bootstrap Job
- With backoffLimit:0 and restartPolicy:Never, the Job will fail fast if frontend is unreachable
- This prevents waiting forever in a retry loop
- The bootstrap script already has proper exit codes on failure

### CNPG Timeouts
- Added `overall_deadline` to prevent inner timeouts from masking the overall timeout
- Now the scenario properly fails if replay doesn't complete within the overall deadline

### test_approvals.py Fixes
- All `asyncio.sleep(0.05)` replaced with `wait_for_interrupt(store, ...)` or `wait_for_run_status(store, ...)`
- Tests now wait for the actual expected condition instead of racing with background updates
- No more flaky tests due to timing issues

## Concerns

- **No concerns**: All items addressed, all tests passing clean

## Status: DONE
