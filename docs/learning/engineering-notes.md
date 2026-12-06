# TaskForge Engineering Notes

Key implementation lessons captured during Phases 0–8:

1. **PostgreSQL `FOR UPDATE SKIP LOCKED` + Fencing Tokens:**
   - Using `SKIP LOCKED` eliminates lock contention between concurrent worker pollers without maintaining a separate Redis broker.
   - Pairing `state = 'running' AND attempts = expected_attempt` inside every running-job SQL mutation prevents paused (`SIGSTOP`), slow, or split-brained workers from overwriting retries or later generations.

2. **Scheduler Leader Election & Connection Poolers:**
   - Session-level `pg_try_advisory_lock(key)` must run on a dedicated direct PostgreSQL connection. PgBouncer/Neon transaction-mode poolers rotate backend sessions between queries and drop session locks unpredictably.
   - Advancing `next_run_at` atomically in the exact same transaction as `enqueue()` ensures a leader crash cannot emit duplicate cron ticks on failover.

3. **Python Soft Timeouts vs Hard Process Kills:**
   - CPython threads cannot be safely killed mid-execution without leaking locks or corrupting `psycopg` connections. Soft timeouts mark the attempt `timed_out`, drop it from heartbeats, and fence out late completion safely; cooperative tasks inspect `ctx.check_cancelled()`.

4. **Frontend UI Performance Under Burst Workloads:**
   - A 500-job demo burst emits hundreds of WebSocket state events per second. Batching incoming events via RxJS `bufferTime(250)` and applying surgical row patches avoids full Angular table re-renders and chart jank.
