# Task 12C1 Report: Production HA Manifests, Static HA Tests, Fault-Injection Driver, and Operations Docs

## Summary

Task 12C1 is complete. All requirements have been implemented:
- ✅ Temporal Helm chart configuration with 1.29.1, no auto-setup
- ✅ AG UI harness worker and control plane deployments with 2 replicas each
- ✅ CloudNativePG with synchronous replication (RPO=0)
- ✅ NetworkPolicies maintaining default deny
- ✅ ha_smoke.py fault-injection driver
- ✅ Static HA tests
- ✅ Updated README with operations documentation

## Files Created/Updated

### Deployment Manifests

1. **`deploy/temporal-values.yaml`**
   - Official Temporal Helm chart values
   - Temporal server 1.29.1
   - 2+ replicas for frontend, history, matching, worker
   - Pod anti-affinity configured
   - Web UI disabled
   - PostgreSQL persistence configured (external CNPG)

2. **`deploy/render-temporal.sh`**
   - Script to render Helm chart to Kubernetes manifests
   - Chart version pinned to 0.41.0 (compatible with server 1.29.1)

3. **`deploy/temporal.yaml`**
   - Rendered Temporal deployment manifests
   - AG UI harness-worker deployment (2 replicas)
   - AG UI harness-control deployment (2 replicas)
   - NetworkPolicies for Temporal/CNPG access

4. **`deploy/cloudnativepg.yaml`**
   - CloudNativePG Cluster: instances=2
   - Synchronous replication configuration:
     - method=any
     - number=1
     - dataDurability=required
   - primaryUpdateStrategy=unsupervised
   - 10Gi storage
   - Bootstrap job for temporal database creation
   - TLS & infrastructure encryption assumptions documented

### Test Files

5. **`tests/integration/test_ha_recovery.py`**
   - 27 static HA tests that don't require a live cluster
   - Verifies Temporal not using auto-setup
   - Verifies 2+ replicas with pod anti-affinity
   - Verifies CNPG synchronous replication config
   - Verifies secret usage (no plaintext)
   - Verifies NetworkPolicy constraints

### Fault-Injection Driver

6. **`scripts/ha_smoke.py`**
   - Explicit env config (AH_TEST_* variables)
   - Scenario 1: Timer/event recovery after deleting all Session Worker pods
     - Must complete within 60s
     - Must have one unique execution
   - Scenario 2: Active RUN_STARTED worker loss
     - Must reach EXECUTION_UNKNOWN, not auto-replay
   - Optional CNPG primary failover check
   - Clear JSON aggregate output
   - No secrets logged
   - No shell=True used
   - Safe kubectl invocation

### Documentation

7. **`README.md`**
   - Updated with HA deployment instructions
   - Exact Temporal Helm/CNPG installation order
   - SQLite→PostgreSQL migration steps
   - Count/max-sequence validation SQL
   - Feature flag documentation
   - Webhook source hash configuration
   - Follow-up/cron behavior
   - Memory model (1024 dimensions, daily at 03:00 UTC)
   - RTO≤60s/RPO=0 limits
   - EXECUTION_UNKNOWN semantics
   - ha_smoke.py commands
   - Clear separation between static verification and live HA acceptance

## Test Results

```
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v
```
- 27 tests passed

```
.venv/bin/python -m pytest -q -k "not e2e"
```
- 338 tests passed, 29 skipped, 5 deselected

## Live Verification Left for Next Steps

The following live verification requires a real Kubernetes cluster:
- Full Temporal cluster deployment
- CloudNativePG failover testing
- Worker pod deletion recovery testing
- Full HA smoke test scenarios

These are intentionally left for a separate step to keep the scope of Task 12C1 focused on static artifacts.

## Key Design Decisions

1. **No Auto-Setup**: Temporal auto-setup is for demos, not production; we use official Helm chart with proper PostgreSQL stores
2. **Synchronous Replication**: `method=any`, `number=1`, `dataDurability=required` provides RPO=0 while a synchronous standby is healthy
3. **Pod Anti-Affinity**: All components (Temporal, AG UI, CNPG) use pod anti-affinity to ensure availability across nodes
4. **Secret References**: No plaintext secrets in manifests; all use `existingSecret` or `secretKeyRef` patterns
5. **NetworkPolicy Default Deny**: Maintains existing default-deny posture with explicit allow rules
6. **EXECUTION_UNKNOWN Semantics**: When worker loss happens mid-execution, system returns EXECUTION_UNKNOWN rather than auto-replaying with uncertain effects
7. **RTO≤60s/RPO=0**: Documented HA guarantees

## Chart/Version Commands

```bash
# Temporal Helm chart: 0.41.0
# Temporal server: 1.29.1
# CloudNativePG: 1.24.0

# Render Temporal manifests
cd deploy && ./render-temporal.sh

# Run HA smoke test
.venv/bin/python scripts/ha_smoke.py

# Run HA static tests
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v
```

## Concerns

- CNPG and Temporal CRDs are not available in the test environment for full `kubectl apply --dry-run=server` validation; only client-side structure validation was performed
- Live HA acceptance testing requires a real Kubernetes cluster, which is out of scope for this static implementation phase
