# TaskForge Benchmarks & Load Test Results

All measurements below were collected directly against PostgreSQL 16 (`postgres:16-alpine`) running in Docker Compose on the local host. No synthetic or theoretical numbers are included.

## Test Environment

- **OS / Architecture:** Linux container (`x86_64`) on Windows Docker Desktop host
- **Allocated Container CPUs:** 16 vCPUs
- **Allocated Memory:** 7.66 GiB RAM
- **Python Runtime:** 3.12.16
- **Database:** PostgreSQL 16 (Docker `postgres:16-alpine`, default settings)
- **Workload Task:** `send_email` (1,000 ms–free in-process demo task) and `slow` (failover test)

---

## 1. HTTP Enqueue & Bulk Load (Locust)

Command:

```bash
locust -f /loadtest/locustfile.py --headless -u 4 -r 2 -t 10s --only-summary --host http://127.0.0.1:8000
```

Configuration: `4` concurrent Locust users, spawn rate `2/s`, `10s` duration, `0.01s–0.05s` wait time, weighted `4:1` between single `POST /api/v1/jobs` and `POST /api/v1/jobs/bulk` (`50` jobs per bulk request).

| Endpoint | Total Requests | Failures | Request Rate | Avg (ms) | Median p50 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `POST /api/v1/jobs` | 59 | 0 (0.00%) | 6.25 req/s | 125 | 140 | 235 | 235 |
| `POST /api/v1/jobs/bulk (x50)` | 13 (650 jobs) | 0 (0.00%) | 1.38 req/s (69.0 jobs/s) | 1748 | 1800 | 2151 | 2151 |
| **Aggregated** | **72** | **0 (0.00%)** | **7.63 req/s** | **418** | **150** | **2151** | **2151** |

Note: Concurrent single-process `POST /api/v1/jobs/bulk` batches lock/insert row-by-row inside `JobBulkCreateView` (`enqueue_with_status` per item rather than `executemany`), creating lock/round-trip contention while 4 HTTP clients run concurrently on a single Uvicorn `--reload` container process.

---

## 2. Multi-Worker Processing Benchmarks (`benchmark_workers.py`)

Command:

```bash
python /loadtest/benchmark_workers.py --jobs 600 --concurrency 4
```

Each run enqueued `600` jobs (`100` sequential `enqueue()` calls + `500` transactional bulk `enqueue()` calls) into a fresh queue before starting `N` `forge_worker` processes with `--concurrency 4` and `--poll-interval 0.05`:

| Workers | Concurrency / Worker | Total Worker Threads | Jobs | Sequential Enqueue (jobs/s) | Transactional Bulk Enqueue (jobs/s) | Drain Duration (s) | Processing Throughput (jobs/s) | Pickup p50 (ms) | Pickup p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 4 | 600 | 113.4 | 160.7 | 9.42 | 63.7 | 7928.3 | 9393.0 |
| 2 | 4 | 8 | 600 | 133.6 | 175.1 | 6.25 | 96.1 | 5993.8 | 6184.1 |
| 4 | 4 | 16 | 600 | 117.8 | 188.8 | 6.09 | 98.6 | 5905.3 | 6076.7 |

*Measurement note on pickup latency:* In this harness, jobs are inserted into PostgreSQL before spawning worker OS processes, so `started_at - run_at` includes both bulk enqueue duration (~3s) and Django/Python subprocess startup time (~2s) before workers begin claiming.

---

## 3. Worker Failure Recovery Measurement

Measured using `measure_failure_recovery()` in `loadtest/benchmark_workers.py`:

- Worker 1 (`--lease-s 3 --heartbeat-interval 1.0`) claimed a `slow` job (`duration_s=2.0`) and was terminated mid-execution via `SIGKILL`.
- Worker 2 (`--reaper-interval 0.5 --poll-interval 0.05`) started immediately after kill, reaped the expired 3s lease, and executed Attempt #2 to `succeeded`.
- **Measured End-to-End Recovery Time (kill to completion):** `5.49 s`.

---

## Observed Bottlenecks

1. **Per-job DB round trips during transactional bulk enqueue:** `enqueue_with_status` executes per-job `SELECT` / `INSERT` / `NOTIFY` queries rather than batched `executemany`, keeping single-process bulk ingress around ~160–190 jobs/s locally and ~69 jobs/s over mixed HTTP requests.
2. **Thread-level DB connection cleanup overhead (`connections.close_all()`):** Closing and reopening PostgreSQL connections around every worker task execution (`execute_job_in_worker_thread`) adds TCP/auth overhead per job; persistent thread-local pooled connections or `pgbouncer` increases throughput beyond ~98 jobs/s when scaling from 2 to 4 workers.
3. **Single Uvicorn `--reload` dev container in Compose:** Local Compose runs Uvicorn in `--reload` single-process mode with HTTP `EnqueueRateThrottle` (`600/min`) enabled. Production should run without `--reload` and size DB connection pools appropriately.
