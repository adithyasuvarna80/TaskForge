"""Synchronous HTTP client for the TaskForge REST API."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import httpx

from taskforge_client.exceptions import (
    AuthenticationError,
    ConnectionError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    ServerError,
    TaskForgeError,
    TimeoutError,
    ValidationError,
)
from taskforge_client.models import BulkEnqueueResult, Job, JobList


def _normalize_aware_datetime(value: datetime, field_name: str) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be a timezone-aware datetime.")
    return value.astimezone(UTC).isoformat()


class TaskForge:
    """Client for submitting and inspecting background jobs in TaskForge."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not isinstance(base_url, str) or not base_url.strip():
            raise ValueError("base_url must be a non-empty URL string.")
        if not isinstance(api_key, str) or not api_key.strip():
            raise ValueError("api_key must be a non-empty API key string.")
        if timeout <= 0:
            raise ValueError("timeout must be greater than 0.")

        self.base_url = base_url.strip().rstrip("/")
        self._client = httpx.Client(
            base_url=self.base_url,
            headers={
                "Authorization": f"Bearer {api_key.strip()}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            timeout=httpx.Timeout(timeout),
            transport=transport,
        )

    def __enter__(self) -> TaskForge:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def enqueue(
        self,
        task: str,
        payload: dict[str, Any] | None = None,
        *,
        queue: str = "default",
        priority: int | None = None,
        run_at: datetime | None = None,
        delay_seconds: float | None = None,
        max_attempts: int | None = None,
        timeout_s: int | None = None,
        idempotency_key: str | None = None,
    ) -> Job:
        """Enqueue a single background job."""
        body: dict[str, Any] = {
            "task": task,
            "payload": payload if payload is not None else {},
            "queue": queue,
        }
        if priority is not None:
            body["priority"] = priority
        if run_at is not None:
            body["run_at"] = _normalize_aware_datetime(run_at, "run_at")
        if delay_seconds is not None:
            body["delay_seconds"] = delay_seconds
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        if timeout_s is not None:
            body["timeout_s"] = timeout_s
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key

        data = self._request("POST", "/api/v1/jobs", json=body)
        return Job.from_dict(data)

    def bulk_enqueue(self, jobs: Sequence[dict[str, Any]]) -> BulkEnqueueResult:
        """Atomically enqueue up to 1,000 jobs in a single request."""
        data = self._request("POST", "/api/v1/jobs/bulk", json={"jobs": list(jobs)})
        return BulkEnqueueResult.from_dict(data)

    def get_job(self, job_id: str | uuid.UUID) -> Job:
        """Fetch a single job by UUID."""
        data = self._request("GET", f"/api/v1/jobs/{job_id}")
        return Job.from_dict(data)

    def list_jobs(
        self,
        *,
        queue: str | None = None,
        state: str | None = None,
        task: str | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        cursor: str | None = None,
        limit: int | None = None,
    ) -> JobList:
        """List jobs with optional filters and keyset cursor pagination."""
        params: dict[str, Any] = {}
        if queue is not None:
            params["queue"] = queue
        if state is not None:
            params["state"] = state
        if task is not None:
            params["task"] = task
        if created_after is not None:
            params["created_after"] = _normalize_aware_datetime(created_after, "created_after")
        if created_before is not None:
            params["created_before"] = _normalize_aware_datetime(created_before, "created_before")
        if cursor is not None:
            params["cursor"] = cursor
        if limit is not None:
            params["limit"] = limit

        data = self._request("GET", "/api/v1/jobs", params=params)
        return JobList.from_dict(data)

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        try:
            response = self._client.request(method, path, **kwargs)
        except httpx.TimeoutException as exc:
            raise TimeoutError(f"Request to {path} timed out: {exc}") from exc
        except httpx.RequestError as exc:
            raise ConnectionError(f"Network error contacting {path}: {exc}") from exc

        if response.is_success:
            return dict(response.json())

        self._raise_for_status(response)
        raise AssertionError("Unreachable")  # pragma: no cover

    def _raise_for_status(self, response: httpx.Response) -> None:
        status_code = response.status_code
        code: str | None = None
        details: Any = None
        message = f"HTTP {status_code}"

        try:
            payload = response.json()
            if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
                err = payload["error"]
                code = err.get("code")
                message = str(err.get("message") or message)
                details = err.get("details")
        except ValueError:
            if response.text:
                message = response.text[:200]

        mapping: dict[int, type[TaskForgeError]] = {
            400: ValidationError,
            401: AuthenticationError,
            403: PermissionDeniedError,
            404: NotFoundError,
            422: ValidationError,
            429: RateLimitError,
        }
        exc_cls = mapping.get(status_code)
        if exc_cls is None:
            exc_cls = ServerError if status_code >= 500 else TaskForgeError

        raise exc_cls(message, status_code=status_code, code=code, details=details)
