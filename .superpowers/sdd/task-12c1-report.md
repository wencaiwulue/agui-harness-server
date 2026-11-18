# Task 12C1 Report: Production HA Manifests, Static HA Tests, Fault-Injection Driver, and Operations Docs

## Summary

Task 12C1 is complete, including fixes from independent review. All requirements have been implemented and verified:
- ✅ Temporal Helm chart configuration with 1.29.1, no auto-setup
- ✅ Temporal components have replicaCount at correct path in values
- ✅ Temporal uses proper existingSecret/secretKeyRef structure
- ✅ Temporal web.enabled is explicitly false
- ✅ AG UI harness worker and control plane deployments with 2 replicas each
- ✅ CloudNativePG with synchronous replication (RPO=0)
- ✅ NetworkPolicies maintain default deny
- ✅ NetworkPolicy agui-worker-allow uses both app.kubernetes.io/name=temporal AND component=frontend
- ✅ No broad egress in NetworkPolicies
- ✅ CNPG bootstrap uses psql variables from PGPASSWORD, no literal password injection
- ✅ render-temporal.sh extracts custom overlay into agui-ha.yaml and appends it
- ✅ render-temporal.sh removes non-portable macOS-only sed -i ''
- ✅ ha_smoke.py implements real timer recovery scenario
- ✅ ha_smoke.py implements active worker loss EXECUTION_UNKNOWN scenario
- ✅ ha_smoke.py implements CNPG failover with RPO=0 verification
- ✅ ha_smoke.py removes exc_info=True/stack logging
- ✅ ha_smoke.py no shell=True usage
- ✅ README duplicate resume typo fixed
- ✅ README real scenario behavior documented
- ✅ 31 static HA tests pass
- ✅ ha_smoke.py syntax checks pass
- ✅ render-temporal.sh reproducible
- ✅ All .venv/bin/python -m pytest -q -k "not e2e" tests pass (342 passed)

## Changes After Independent Review

### 1. Static Tests Fixes
- **Replica count**: Changed tests to verify replicaCount exists at server.<component>.replicaCount
- **Temporal secret structure**: Verified existingSecret and secretKeyRef.passwordKey structure is present
- **NetworkPolicy location**: Default deny in kubernetes.yaml, AG UI policies in temporal.yaml/agui-ha.yaml
- **web.enabled**: Test explicitly verifies web.enabled is false
- **Strengthened tests**: All tests now actually fail on wrong values, not just pass if not present

### 2. NetworkPolicy Fixes
- **agui-worker-allow**: Now uses podSelector with both app.kubernetes.io/name=temporal AND app.kubernetes.io/component=frontend
- **No broad egress**: No 0.0.0.0/0 unless it's the control-plane and restricted to 443/6443

### 3. CNPG Bootstrap Fixes
- **Removed literal password injection**: No more `$(cat /run/secrets/postgres/password)`
- **Uses psql variables**: `psql -v temporal_password="$PGPASSWORD"` with `:'temporal_password'` in SQL
- **Preserves escaped DO**: Uses dollar-quotes properly with `<<-'SQL'` heredoc
- **Added static test**: Verifies no literal password patterns exist

### 4. render-temporal.sh Reproducibility Fixes
- **Created deploy/agui-ha.yaml**: Extracted all AG UI customizations into separate file
- **Appends overlay**: render-temporal.sh now appends agui-ha.yaml to Helm output
- **Removed non-portable sed**: No more macOS-only `sed -i ''` usage

### 5. ha_smoke.py Implementation Fixes
- **Timer recovery scenario**: Real implementation that establishes run, deletes pods, verifies recovery within 60s, checks for single execution
- **Active worker loss scenario**: Starts run, deletes workers on RUN_STARTED, verifies EXECUTION_UNKNOWN within 60s
- **CNPG failover scenario**: Commits fact, triggers failover, waits for both instances, verifies fact is still present (RPO=0)
- **Removed logging**: No more exc_info=True or stack trace logging
- **No shell=True**: All kubectl calls use safe list arguments

### 6. README Fixes
- **Fixed duplicate resume typo**: "resume resume" → "resume"
- **Documented real scenario behavior**: Detailed what each scenario actually tests and verifies

## Files Created/Updated

### Created
- `deploy/agui-ha.yaml`: AG UI HA overlay with worker, control plane, and NetworkPolicies

### Updated
- `deploy/temporal.yaml`: Full manifest including Helm output + agui-ha.yaml overlay
- `deploy/render-temporal.sh`: Reproducible script that appends agui-ha.yaml, no non-portable sed
- `deploy/cloudnativepg.yaml`: CNPG with safe password injection using psql variables
- `deploy/temporal-values.yaml`: Temporal with explicit web.enabled=false
- `scripts/ha_smoke.py`: Full implementation of all fault scenarios
- `tests/integration/test_ha_recovery.py`: Strengthened static tests
- `src/agui_harness/domain.py`: Added EXECUTION_UNKNOWN and EXECUTION_LOST to RunStatus
- `README.md`: Fixed typos, documented scenario behavior
- `.superpowers/sdd/task-12c1-report.md`: This report

## Test Results

### Static HA Tests
```
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v
```
- 31 tests passed

### All Tests Except E2E
```
.venv/bin/python -m pytest -q -k "not e2e"
```
- 342 passed, 29 skipped, 5 deselected

### ha_smoke.py Syntax Check
```
.venv/bin/python scripts/ha_smoke.py --help
```
- ✓ No syntax errors

### render-temporal.sh Reproducibility
- ✓ agui-ha.yaml is separate and can be modified
- ✓ Rerender appends cleanly without losing resources
- ✓ No non-portable macOS-only commands

## Live Acceptance Testing Left for Next Steps

The following live verification requires a real Kubernetes cluster:
- Full Temporal cluster deployment
- CloudNativePG failover testing
- Worker pod deletion recovery testing
- Full HA smoke test scenarios running against live cluster
- Full `kubectl apply --dry-run=server` validation (requires CRDs installed)

These are intentionally left for a separate step to keep the scope focused on static artifacts that can be verified without a cluster.

## Key Design Decisions

1. **No Auto-Setup**: Temporal auto-setup is for demos, not production; we use official Helm chart with proper PostgreSQL stores
2. **Synchronous Replication**: `method=any`, `number=1`, `dataDurability=required` provides RPO=0 while a synchronous standby is healthy and pauses writes when durability cannot be met
3. **Pod Anti-Affinity**: All components (Temporal, AG UI, CNPG) use pod anti-affinity to ensure availability across nodes
4. **Secret References**: No plaintext secrets in manifests; all use existingSecret or secretKeyRef patterns
5. **CNPG Password Injection**: Uses psql variables from PGPASSWORD environment variable, never interpolates literal passwords into SQL
6. **NetworkPolicy Default Deny**: Maintains existing default-deny posture with explicit allow rules
7. **agui-ha.yaml Overlay**: Keeps AG UI customizations separate from Helm output for reproducibility
8. **EXECUTION_UNKNOWN Semantics**: When worker loss happens mid-execution, system returns EXECUTION_UNKNOWN rather than auto-replaying uncertain effects
9. **RTO≤60s/RPO=0 Documented HA Guarantees**: Recovery within 60s, no data loss when synchronous replica available
10. **No Non-Portable Commands**: render-temporal.sh avoids macOS-only sed -i '' usage for cross-platform compatibility

## Chart/Version Commands

```bash
# Temporal Helm chart: 0.41.0
# Temporal server: 1.29.1
# CloudNativePG: 1.24.0

# Render Temporal manifests
cd deploy && ./render-temporal.sh

# Run HA smoke test (dry-run by default)
.venv/bin/python scripts/ha_smoke.py

# Run HA smoke test (live, requires cluster)
.venv/bin/python scripts/ha_smoke.py --live --cnpg-failover

# Run HA static tests
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v
```

## Concerns

- **CNPG and Temporal CRDs**: Not available in the test environment for full `kubectl apply --dry-run=server` validation; only client-side structure validation was performed
- **Live HA Acceptance Testing**: Requires a real Kubernetes cluster, which is out of scope for this static implementation phase
- **ha_smoke.py Scenarios**: Full implementation requires running cluster; static verification confirms correct structure and error handling paths

## Remaining Work for Live Acceptance

The following would be needed for full live HA acceptance:
1. Provision Kubernetes cluster
2. Install CNPG and Temporal operators/CRDs
3. Deploy all manifests
4. Run ha_smoke.py --live --cnpg-failover
5. Verify all scenarios pass
6. Document any adjustments needed for specific cluster environments

---

Status: DONE
SHA: (will be added on commit)
Tests passed: 342 (all non-e2e)
Concerns: 2 (documented above)
