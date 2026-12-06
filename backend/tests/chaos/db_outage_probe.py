"""Docker-orchestrated 30-second PostgreSQL outage chaos verifier (Prompt 7.2 Scenario 3).

Usage:
    docker compose exec -T api python /app/tests/chaos/db_outage_probe.py --prepare
    docker compose pause db
    docker compose exec -T api python /app/tests/chaos/db_outage_probe.py --during-outage
    docker compose unpause db
    docker compose exec -T api python /app/tests/chaos/db_outage_probe.py --verify-recovery
"""

from __future__ import annotations

import argparse
import contextlib
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings.dev")
django.setup()

from forge.enqueue import enqueue  # noqa: E402
from forge.models import JobState, Queue  # noqa: E402

PID_FILE = Path("/tmp/taskforge_chaos_worker.pid")  # noqa: S108
JOB_FILE = Path("/tmp/taskforge_chaos_job_id.txt")  # noqa: S108
READY_URL = "http://127.0.0.1:8000/readyz"


def _ready_status() -> int:
    try:
        with urllib.request.urlopen(READY_URL, timeout=3.0) as resp:  # noqa: S310
            return int(resp.status)
    except urllib.error.HTTPError as exc:
        return int(exc.code)
    except Exception:
        return 0


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def cmd_prepare() -> None:
    if PID_FILE.exists():
        with contextlib.suppress(Exception):
            old_pid = int(PID_FILE.read_text().strip())
            os.kill(old_pid, signal.SIGTERM)
        PID_FILE.unlink(missing_ok=True)

    status = _ready_status()
    if status != 200:
        raise RuntimeError(f"Expected /readyz=200 before chaos outage, got {status}")

    Queue.objects.get_or_create(name="chaos-db-outage")
    proc = subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "/app/manage.py",
            "forge_worker",
            "--queues",
            "chaos-db-outage",
            "--worker-id",
            "chaos-db-survivor",
            "--poll-interval",
            "0.2",
            "--heartbeat-interval",
            "2.0",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    PID_FILE.write_text(str(proc.pid))

    pre_job = enqueue("send_email", {"to": "pre-outage@example.com"}, queue="chaos-db-outage")
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        pre_job.refresh_from_db()
        if pre_job.state == JobState.SUCCEEDED:
            break
        time.sleep(0.2)
    if pre_job.state != JobState.SUCCEEDED:
        raise RuntimeError("Pre-outage canary job did not finish before outage.")
    JOB_FILE.write_text(str(pre_job.id))
    sys.stdout.write(
        f"[prepare] Worker PID={proc.pid} active; pre-outage job {pre_job.id} succeeded.\n"
    )


def cmd_during_outage(seconds: int) -> None:
    pid = int(PID_FILE.read_text().strip())
    sys.stdout.write(
        f"[outage] Holding PostgreSQL paused for {seconds}s; monitoring worker PID={pid}...\n"
    )
    sys.stdout.flush()
    time.sleep(2.0)
    status = _ready_status()
    sys.stdout.write(f"[outage] Observed /readyz status while DB paused: {status}\n")
    sys.stdout.flush()
    time.sleep(max(1, seconds - 2))
    if not _pid_alive(pid):
        raise RuntimeError(f"Worker PID={pid} crashed during DB outage instead of recovering!")
    sys.stdout.write(f"[outage] Worker PID={pid} stayed alive throughout {seconds}s outage.\n")


def cmd_verify_recovery() -> None:
    pid = int(PID_FILE.read_text().strip())
    try:
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if _ready_status() == 200:
                break
            time.sleep(0.5)
        if _ready_status() != 200:
            raise RuntimeError("API /readyz did not recover to 200 after DB unpause.")

        post_job = enqueue("send_email", {"to": "post-outage@example.com"}, queue="chaos-db-outage")
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            post_job.refresh_from_db()
            if post_job.state == JobState.SUCCEEDED:
                break
            time.sleep(0.2)
        if post_job.state != JobState.SUCCEEDED:
            raise RuntimeError(
                f"Worker PID={pid} failed to recover post-outage job; state={post_job.state}"
            )
        sys.stdout.write(
            f"[recovery] /readyz=200 and same worker PID={pid} completed job {post_job.id}!\n"
        )
    finally:
        with contextlib.suppress(OSError):
            os.kill(pid, signal.SIGTERM)
        PID_FILE.unlink(missing_ok=True)
        JOB_FILE.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--prepare", action="store_true")
    parser.add_argument("--during-outage", action="store_true")
    parser.add_argument("--verify-recovery", action="store_true")
    parser.add_argument("--seconds", type=int, default=30)
    args = parser.parse_args()

    if args.prepare:
        cmd_prepare()
    elif args.during_outage:
        cmd_during_outage(args.seconds)
    elif args.verify_recovery:
        cmd_verify_recovery()
    else:
        raise SystemExit("Specify --prepare, --during-outage, or --verify-recovery.")


if __name__ == "__main__":
    main()
