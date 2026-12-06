"""Unit tests for SSRF guards, header redaction, and HMAC-SHA256 webhook signing."""

from __future__ import annotations

import hashlib
import hmac
import socket

import httpx
import pytest

from forge.http_task import (
    SSRFError,
    compute_webhook_signature,
    http_callback,
    redact_headers,
    validate_callback_url,
)
from forge.ids import uuid7
from forge.registry import JobContext, PermanentError


def _public_resolver(host: str, port: int) -> list[str]:
    if host == "example.com":
        return ["93.184.216.34"]
    if host == "private.attacker.test":
        return ["10.0.0.5"]
    if host == "metadata.attacker.test":
        return ["169.254.169.254"]
    if host == "mapped.attacker.test":
        return ["::ffff:127.0.0.1"]
    raise socket.gaierror(f"unknown test host: {host}")


def test_compute_webhook_signature_matches_rfc_hmac_sha256() -> None:
    """Signature uses sha256=<hex> HMAC-SHA256 over the exact encoded body bytes."""
    secret = "test-webhook-secret"
    body = b'{"event":"order.paid","amount":42}'
    expected = "sha256=" + hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    assert compute_webhook_signature(secret, body) == expected


def test_ssrf_blocks_localhost_private_link_local_and_bad_schemes() -> None:
    """validate_callback_url rejects localhost, private/link-local IPs, userinfo, and non-HTTP."""
    blocked = (
        "http://localhost/hook",
        "http://127.0.0.1:8000/hook",
        "http://[::1]/hook",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.1.2.3/internal",
        "http://172.16.0.1/internal",
        "http://192.168.1.1/admin",
        "http://0.0.0.0/admin",
        "http://private.attacker.test/hook",
        "http://metadata.attacker.test/hook",
        "http://mapped.attacker.test/hook",
        "http://user:pass@example.com/hook",
        "file:///etc/passwd",
        "ftp://example.com/file",
    )
    for url in blocked:
        with pytest.raises(SSRFError):
            validate_callback_url(url, resolver=_public_resolver)

    valid_url = "https://example.com/webhooks/taskforge"
    assert validate_callback_url(valid_url, resolver=_public_resolver) == valid_url


def test_redirect_to_private_destination_is_blocked(monkeypatch: pytest.MonkeyPatch) -> None:
    """Redirects to private/metadata destinations fail SSRF validation before following hop."""
    monkeypatch.setenv("TASKFORGE_WEBHOOK_SECRET", "env-secret-value")
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(302, headers={"Location": "http://169.254.169.254/latest/meta-data/"})

    ctx = JobContext(job_id=uuid7(), attempt=1, task="http_callback")
    with pytest.raises(SSRFError):
        http_callback(
            ctx,
            {"url": "https://example.com/start", "method": "POST", "body": {"hello": "world"}},
            transport=httpx.MockTransport(handler),
            resolver=_public_resolver,
        )
    assert calls == ["https://example.com/start"]


def test_redact_headers_masks_sensitive_credentials() -> None:
    """Sensitive auth, cookie, and signature headers are redacted cleanly."""
    redacted = redact_headers(
        {
            "Authorization": "Bearer secret-jwt",
            "X-API-Key": "tf_live_abc",
            "Cookie": "session=xyz",
            "X-TaskForge-Signature": "sha256=deadbeef",
            "Content-Type": "application/json",
        }
    )
    assert redacted["Authorization"] == "[REDACTED]"
    assert redacted["X-API-Key"] == "[REDACTED]"
    assert redacted["Cookie"] == "[REDACTED]"
    assert redacted["X-TaskForge-Signature"] == "[REDACTED]"
    assert redacted["Content-Type"] == "application/json"


def test_http_callback_status_codes_timeouts_and_signature_verification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """http_callback sends X-TaskForge-Signature and maps 2xx/4xx/5xx/timeouts cleanly."""
    secret = "whsec_unit_secret"
    monkeypatch.setenv("TASKFORGE_WEBHOOK_SECRET", secret)
    captured_requests: list[httpx.Request] = []

    def ok_handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append(request)
        return httpx.Response(202, json={"accepted": True})

    ctx = JobContext(job_id=uuid7(), attempt=1, task="http_callback")
    res = http_callback(
        ctx,
        {
            "url": "https://example.com/cb",
            "method": "POST",
            "headers": {"X-Custom": "1"},
            "body": {"job": "demo"},
        },
        transport=httpx.MockTransport(ok_handler),
        resolver=_public_resolver,
    )
    assert res["status_code"] == 202
    assert len(captured_requests) == 1
    sent = captured_requests[0]
    expected_sig = compute_webhook_signature(secret, sent.content)
    assert sent.headers["X-TaskForge-Signature"] == expected_sig
    assert sent.headers["X-Custom"] == "1"

    # 4xx -> PermanentError
    with pytest.raises(PermanentError):
        http_callback(
            ctx,
            {"url": "https://example.com/bad", "method": "POST", "body": {}},
            transport=httpx.MockTransport(lambda req: httpx.Response(400, text="bad request")),
            resolver=_public_resolver,
        )

    # 5xx -> retryable exception (not PermanentError)
    with pytest.raises(RuntimeError) as exc_5xx:
        http_callback(
            ctx,
            {"url": "https://example.com/err", "method": "POST", "body": {}},
            transport=httpx.MockTransport(lambda req: httpx.Response(503, text="unavailable")),
            resolver=_public_resolver,
        )
    assert not isinstance(exc_5xx.value, PermanentError)

    # Network timeout -> retryable exception
    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    with pytest.raises(httpx.TimeoutException):
        http_callback(
            ctx,
            {"url": "https://example.com/slow", "method": "GET", "timeout_s": 1.0},
            transport=httpx.MockTransport(timeout_handler),
            resolver=_public_resolver,
        )
