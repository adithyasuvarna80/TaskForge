"""Locust load testing script for TaskForge REST enqueue endpoints (Prompt 7.3)."""

from __future__ import annotations

import os
import uuid
from typing import Any

from locust import HttpUser, between, task


class TaskForgeProducerUser(HttpUser):
    """Simulates producers hitting single and bulk enqueue API endpoints."""

    wait_time = between(0.01, 0.05)

    def on_start(self) -> None:
        token = os.environ.get("TASKFORGE_API_KEY", "").strip()
        if not token:
            username = os.environ.get("TASKFORGE_USERNAME", "locust_admin")
            password = os.environ.get("TASKFORGE_PASSWORD", "locust-bench-password")
            resp = self.client.post(
                "/api/v1/auth/login",
                json={"username": username, "password": password},
                name="/api/v1/auth/login",
            )
            if resp.status_code == 200:
                token = str(resp.json().get("access", ""))
        self.headers: dict[str, str] = {"Authorization": f"Bearer {token}"} if token else {}

    @task(4)
    def enqueue_single(self) -> None:
        payload: dict[str, Any] = {
            "task": "send_email",
            "queue": "emails",
            "payload": {"to": f"user-{uuid.uuid4().hex[:8]}@example.com"},
        }
        self.client.post(
            "/api/v1/jobs",
            json=payload,
            headers=self.headers,
            name="POST /api/v1/jobs",
        )

    @task(1)
    def enqueue_bulk_50(self) -> None:
        jobs = [
            {
                "task": "resize_image",
                "queue": "default",
                "payload": {"image_id": f"img-{idx}", "width": 800, "height": 600},
            }
            for idx in range(50)
        ]
        self.client.post(
            "/api/v1/jobs/bulk",
            json={"jobs": jobs},
            headers=self.headers,
            name="POST /api/v1/jobs/bulk (x50)",
        )
