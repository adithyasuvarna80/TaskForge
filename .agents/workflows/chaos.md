---
description: Execute defined TaskForge chaos scenarios against real infrastructure and report exact outcomes
---

# Chaos Workflow

1. **Pre-Flight Check**
   - Verify Docker / PostgreSQL 16 and the target worker/scheduler/API containers are running cleanly.
   - Confirm no destructive commands run against non-test databases.

2. **Execute Failure Scenarios**
   - Run the defined chaos scenarios (e.g., `make chaos`):
     1. Kill a worker mid-execution (`SIGKILL`) and verify lease expiration + recovery.
     2. Pause a worker (`SIGSTOP`) for 60s and resume (`SIGCONT`) to verify stale-worker fencing.
     3. Simulate a 30s PostgreSQL outage and verify worker/API recovery.
     4. Send `SIGTERM` to a worker during active load and verify graceful drain.
     5. Run three concurrent schedulers and verify zero duplicate cron executions.
     6. Submit 50 identical idempotency-key jobs concurrently and verify exactly one job row is created.
     7. Execute a poison-pill job and verify retry exhaustion into the DLQ.

3. **Verify Invariants & Report**
   - Inspect database counts, attempt histories, and logs.
   - Report exact observed pass/fail outcomes per scenario without extrapolating unrun checks.
