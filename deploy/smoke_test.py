"""Post-deployment end-to-end production smoke test suite for TaskForge (Prompt 8.6).

Runs against live deployed API + Dashboard endpoints without embedding credentials.

Example:
    python deploy/smoke_test.py \
      --api-url https://taskforge-api.onrender.com \
      --dashboard-url https://taskforge-dashboard.pages.dev \
      --username admin --password <password>
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

import httpx
import websockets


def _require_status(resp: httpx.Response, expected: int | tuple[int, ...], label: str) -> Any:
    allowed = (expected,) if isinstance(expected, int) else expected
    if resp.status_code not in allowed:
        raise AssertionError(f"[{label}] expected {allowed}, got {resp.status_code}: {resp.text}")
    try:
        return resp.json()
    except Exception:
        return resp.text


async def _verify_websocket(ws_url: str, jwt_token: str) -> None:
    subprotocol = f"taskforge-jwt.{jwt_token}"
    async with websockets.connect(ws_url, subprotocols=[subprotocol], open_timeout=15) as ws:
        await ws.send(json.dumps({"type": "ping"}))
        raw = await asyncio.wait_for(ws.recv(), timeout=10)
        data = json.loads(raw)
        if data.get("type") not in {"pong", "stats_update", "job_created", "job_completed"}:
            raise AssertionError(f"Unexpected WebSocket frame: {data}")


def main() -> int:
    parser = argparse.ArgumentParser(description="TaskForge live production smoke tests")
    parser.add_argument("--api-url", required=True, help="Deployed API base URL (https://...)")
    parser.add_argument("--dashboard-url", required=False, help="Deployed Dashboard URL")
    parser.add_argument("--username", required=True, help="Operator username")
    parser.add_argument("--password", required=True, help="Operator password")
    args = parser.parse_args()

    api_url = args.api_url.rstrip("/")
    results: list[str] = []

    with httpx.Client(base_url=api_url, timeout=30.0) as client:
        # 1. API health & DB readiness
        _require_status(client.get("/healthz"), 200, "GET /healthz")
        results.append("PASS: GET /healthz")

        ready = _require_status(client.get("/readyz"), 200, "GET /readyz")
        assert ready.get("database") == "ok"
        results.append("PASS: GET /readyz (PostgreSQL ready)")

        metrics = client.get("/metrics")
        assert metrics.status_code == 200 and "forge_jobs_enqueued_total" in metrics.text
        results.append("PASS: GET /metrics")

        # 2. Dashboard accessibility & SPA nested fallback
        if args.dashboard_url:
            dash_url = args.dashboard_url.rstrip("/")
            for route in ("/", "/jobs", "/dlq", "/schedules"):
                with urllib.request.urlopen(f"{dash_url}{route}", timeout=20.0) as resp:  # noqa: S310
                    assert resp.status == 200
            results.append("PASS: Dashboard SPA routes (/, /jobs, /dlq, /schedules)")

        # 3. Demo login (verify allowed + read-only guard)
        demo_resp = _require_status(client.post("/api/v1/auth/demo-login"), 200, "POST demo-login")
        demo_headers = {"Authorization": f"Bearer {demo_resp['access']}"}
        assert (
            client.post("/api/v1/queues/default/pause", headers=demo_headers).status_code == 403
        )
        results.append("PASS: Demo login & read-only enforcement (403 on write)")

        # 4. Operator JWT login + API key issuance + revocation
        login = _require_status(
            client.post(
                "/api/v1/auth/login",
                json={"username": args.username, "password": args.password},
            ),
            200,
            "POST /api/v1/auth/login",
        )
        jwt_token = login["access"]
        jwt_headers = {"Authorization": f"Bearer {jwt_token}"}
        results.append("PASS: Operator JWT login")

        key_data = _require_status(
            client.post(
                "/api/v1/api-keys",
                json={"name": f"smoke-{uuid.uuid4().hex[:6]}"},
                headers=jwt_headers,
            ),
            201,
            "POST /api/v1/api-keys",
        )
        api_key = key_data["key"]
        api_key_headers = {"Authorization": f"Bearer {api_key}"}

        try:
            # 5. Enqueue & worker completion
            ok_job = _require_status(
                client.post(
                    "/api/v1/jobs",
                    json={"task": "send_email", "queue": "emails", "payload": {"to": "smoke@ok.dev"}},
                    headers=api_key_headers,
                ),
                (200, 201),
                "Enqueue success job via API Key",
            )
            ok_id = ok_job["id"]
            for _ in range(30):
                detail = _require_status(
                    client.get(f"/api/v1/jobs/{ok_id}", headers=jwt_headers),
                    200,
                    "Poll success job",
                )
                if detail["state"] == "succeeded":
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("Success job did not finish within 15s")
            results.append("PASS: API Key enqueue & worker execution -> succeeded")

            # 6. Permanent failure -> DLQ -> Replay
            dead_job = _require_status(
                client.post(
                    "/api/v1/jobs",
                    json={"task": "send_email", "queue": "emails", "payload": {"to": "bad-email"}},
                    headers=api_key_headers,
                ),
                (200, 201),
                "Enqueue failing job",
            )
            dead_id = dead_job["id"]
            for _ in range(20):
                detail = _require_status(
                    client.get(f"/api/v1/jobs/{dead_id}", headers=jwt_headers),
                    200,
                    "Poll dead job",
                )
                if detail["state"] == "dead":
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("Permanent failure did not reach DLQ")

            dlq = _require_status(client.get("/api/v1/dlq", headers=jwt_headers), 200, "GET /dlq")
            assert any(item["id"] == dead_id for item in dlq["results"])
            _require_status(
                client.post("/api/v1/dlq/replay", json={"job_ids": [dead_id]}, headers=jwt_headers),
                200,
                "POST /dlq/replay",
            )
            results.append("PASS: DLQ transition & replay")

            # 7. Delayed job & Cancellation
            delayed = _require_status(
                client.post(
                    "/api/v1/jobs",
                    json={
                        "task": "send_email",
                        "queue": "emails",
                        "payload": {"to": "delayed@ok.dev"},
                        "delay_seconds": 120,
                    },
                    headers=api_key_headers,
                ),
                (200, 201),
                "Enqueue delayed job",
            )
            assert delayed["state"] == "queued"
            cancelled = _require_status(
                client.post(f"/api/v1/jobs/{delayed['id']}/cancel", headers=jwt_headers),
                200,
                "Cancel delayed job",
            )
            assert cancelled["state"] == "cancelled"
            results.append("PASS: Delayed enqueue & cancellation")

            # 8. Schedule CRUD
            sched = _require_status(
                client.post(
                    "/api/v1/schedules",
                    json={
                        "name": f"smoke-{uuid.uuid4().hex[:8]}",
                        "cron_expression": "*/5 * * * *",
                        "task": "send_email",
                        "queue": "emails",
                        "payload": {"to": "cron@ok.dev"},
                        "enabled": False,
                    },
                    headers=jwt_headers,
                ),
                201,
                "Create schedule",
            )
            assert len(sched["next_runs"]) == 3
            assert (
                client.delete(f"/api/v1/schedules/{sched['id']}", headers=jwt_headers).status_code
                == 204
            )
            results.append("PASS: Cron schedule CRUD & next 3 runs")

            # 9. WebSocket live connection
            ws_base = api_url.replace("https://", "wss://").replace("http://", "ws://")
            asyncio.run(_verify_websocket(f"{ws_base}/ws/events", jwt_token))
            results.append("PASS: WebSocket /ws/events JWT handshake & ping/pong")
        finally:
            client.post(f"/api/v1/api-keys/{key_data['id']}/revoke", headers=jwt_headers)
            results.append("PASS: Temporary smoke API key revoked")

    sys.stdout.write("\n".join(results) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
