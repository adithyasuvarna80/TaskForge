"""Built-in demo tasks for local verification, load testing, and dashboard demos."""

from __future__ import annotations

import time
from typing import Any

from forge.registry import JobContext, PermanentError, task

_MAX_DEMO_SLOW_SECONDS = 15.0


@task("send_email", queue="emails", max_attempts=5)
def send_email(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
    """Simulate sending a transactional email."""
    recipient = payload.get("to")
    if not isinstance(recipient, str) or "@" not in recipient:
        raise PermanentError("Invalid or missing recipient 'to' email address.")
    subject = str(payload.get("subject", "(no subject)"))
    ctx.check_cancelled()
    ctx.logger.info("demo_send_email", recipient=recipient, subject=subject)
    return {
        "status": "sent",
        "to": recipient,
        "subject": subject,
        "attempt": ctx.attempt,
    }


@task("resize_image", queue="default", max_attempts=3)
def resize_image(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
    """Simulate resizing an image asset."""
    image_id = payload.get("image_id")
    if not isinstance(image_id, str) or not image_id.strip():
        raise PermanentError("Invalid or missing 'image_id'.")
    width = int(payload.get("width", 800))
    height = int(payload.get("height", 600))
    if width < 1 or height < 1:
        raise PermanentError("Image dimensions must be positive integers.")
    ctx.check_cancelled()
    ctx.logger.info("demo_resize_image", image_id=image_id, width=width, height=height)
    return {
        "status": "resized",
        "image_id": image_id,
        "width": width,
        "height": height,
    }


@task("flaky", queue="default", max_attempts=4)
def flaky(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
    """Fail until ``fail_until_attempt`` is reached, then succeed."""
    fail_until = int(payload.get("fail_until_attempt", 2))
    ctx.check_cancelled()
    if ctx.attempt < fail_until:
        ctx.logger.warning("demo_flaky_attempt_failed", fail_until=fail_until)
        raise RuntimeError(f"Simulated transient failure on attempt {ctx.attempt}.")
    ctx.logger.info("demo_flaky_attempt_succeeded", fail_until=fail_until)
    return {"status": "recovered", "attempt": ctx.attempt}


@task("slow", queue="default", max_attempts=3)
def slow(ctx: JobContext, payload: dict[str, Any]) -> dict[str, Any]:
    """Sleep in short cancellable increments, bounded safely below the 30s lease."""
    duration_s = float(payload.get("duration_s", 0.5))
    if duration_s < 0 or duration_s > _MAX_DEMO_SLOW_SECONDS:
        raise PermanentError(
            f"duration_s must be between 0 and {_MAX_DEMO_SLOW_SECONDS} seconds "
            "to remain safely within the default 30s lease."
        )

    deadline = time.monotonic() + duration_s
    while True:
        ctx.check_cancelled()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(0.1, remaining))

    return {"status": "completed", "slept_s": duration_s}
