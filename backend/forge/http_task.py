"""Built-in SSRF-safe, HMAC-SHA256 signed HTTP callback task handler."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import os
import socket
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx

from forge.registry import DuplicateTaskError, JobContext, PermanentError, task

HTTP_CALLBACK_TASK_NAME = "http_callback"
ALLOWED_HTTP_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"})
DEFAULT_REQUEST_TIMEOUT_S = 10.0
MAX_REQUEST_TIMEOUT_S = 30.0
MAX_REDIRECT_HOPS = 5
MAX_RESPONSE_PREVIEW_CHARS = 512

SENSITIVE_HEADER_NAMES = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "cookie",
        "set-cookie",
        "x-taskforge-signature",
    }
)

_BLOCKED_HOSTNAMES = frozenset({"localhost", "localhost.localdomain"})


class SSRFError(PermanentError):
    """Raised when an HTTP callback targets a disallowed or private destination."""


def compute_webhook_signature(secret: str | bytes, body: bytes) -> str:
    """Compute ``sha256=<hex>`` HMAC-SHA256 signature over raw request body bytes."""
    key_bytes = secret.encode("utf-8") if isinstance(secret, str) else secret
    digest = hmac.new(key_bytes, body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def redact_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    """Return a shallow copy of headers with credential/signature values masked."""
    if not headers:
        return {}
    return {
        k: ("[REDACTED]" if k.lower() in SENSITIVE_HEADER_NAMES else v) for k, v in headers.items()
    }


def _check_ip_allowed(raw_ip: str) -> None:
    try:
        addr = ipaddress.ip_address(raw_ip)
    except ValueError as exc:
        raise SSRFError(f"Invalid resolved IP address: {raw_ip!r}") from exc

    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped

    if (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
        or not addr.is_global
    ):
        raise SSRFError(f"Blocked non-public destination IP: {addr}")


def _default_resolver(hostname: str, port: int) -> list[str]:
    infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    ips: list[str] = []
    for info in infos:
        sockaddr = info[4]
        if sockaddr and isinstance(sockaddr[0], str):
            ip_str = sockaddr[0].split("%", 1)[0]
            if ip_str not in ips:
                ips.append(ip_str)
    return ips


def validate_callback_url(
    url: str,
    *,
    resolver: Callable[[str, int], list[str]] | None = None,
) -> str:
    """Validate URL scheme, host, and resolved IPs against SSRF restrictions."""
    if not isinstance(url, str) or not url.strip():
        raise SSRFError("url must be a non-empty string.")
    cleaned = url.strip()
    parsed = urlparse(cleaned)

    if parsed.scheme.lower() not in {"http", "https"}:
        raise SSRFError(f"Unsupported URL scheme {parsed.scheme!r}; only http/https allowed.")
    if parsed.username or parsed.password:
        raise SSRFError("URLs containing embedded credentials are not allowed.")

    hostname = parsed.hostname
    if not hostname:
        raise SSRFError("URL must include a valid hostname.")

    lowered = hostname.lower().rstrip(".")
    if lowered in _BLOCKED_HOSTNAMES or lowered.endswith(".localhost"):
        raise SSRFError(f"Blocked local hostname {hostname!r}.")

    try:
        _check_ip_allowed(lowered)
    except SSRFError as exc:
        # Either it's a blocked literal IP, or it's a hostname needing DNS resolution.
        try:
            ipaddress.ip_address(lowered)
        except ValueError:
            pass
        else:
            raise exc
    else:
        return cleaned

    port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    resolve_fn = resolver if resolver is not None else _default_resolver
    try:
        resolved_ips = resolve_fn(hostname, port)
    except OSError as exc:
        raise PermanentError(f"Failed to resolve callback host {hostname!r}: {exc}") from exc

    if not resolved_ips:
        raise SSRFError(f"Callback host {hostname!r} resolved to no IP addresses.")
    for ip_str in resolved_ips:
        _check_ip_allowed(ip_str)

    return cleaned


def _encode_body(payload: dict[str, Any]) -> tuple[bytes, str | None]:
    if "body" not in payload or payload["body"] is None:
        return b"", None
    body = payload["body"]
    if isinstance(body, dict | list):
        encoded = json.dumps(body, allow_nan=False, separators=(",", ":")).encode("utf-8")
        return encoded, "application/json"
    if isinstance(body, str):
        return body.encode("utf-8"), None
    raise PermanentError("HTTP callback 'body' must be a dict, list, string, or null.")


def _build_client(timeout_s: float, transport: httpx.BaseTransport | None) -> httpx.Client:
    return httpx.Client(
        timeout=httpx.Timeout(timeout_s),
        follow_redirects=False,
        transport=transport,
    )


def _get_signing_secret() -> str:
    secret = os.environ.get("TASKFORGE_WEBHOOK_SECRET", "").strip()
    if not secret:
        raise PermanentError(
            "TASKFORGE_WEBHOOK_SECRET environment variable must be set for HTTP callbacks."
        )
    return secret


def http_callback(
    ctx: JobContext,
    payload: dict[str, Any],
    *,
    transport: httpx.BaseTransport | None = None,
    resolver: Callable[[str, int], list[str]] | None = None,
) -> dict[str, Any]:
    """Execute an SSRF-validated, HMAC-signed HTTP callback request."""
    url = str(payload.get("url") or "")
    method = str(payload.get("method") or "POST").strip().upper()
    if method not in ALLOWED_HTTP_METHODS:
        raise PermanentError(f"HTTP method {method!r} is not permitted.")

    raw_timeout = payload.get("timeout_s", DEFAULT_REQUEST_TIMEOUT_S)
    if (
        isinstance(raw_timeout, bool)
        or not isinstance(raw_timeout, int | float)
        or raw_timeout <= 0
    ):
        raise PermanentError("timeout_s must be a positive number.")
    timeout_s = min(float(raw_timeout), MAX_REQUEST_TIMEOUT_S)

    raw_headers = payload.get("headers") or {}
    if not isinstance(raw_headers, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in raw_headers.items()
    ):
        raise PermanentError("headers must be a mapping of string keys to string values.")

    body_bytes, inferred_content_type = _encode_body(payload)
    secret = _get_signing_secret()
    signature = compute_webhook_signature(secret, body_bytes)

    headers: dict[str, str] = dict(raw_headers)
    if inferred_content_type and not any(k.lower() == "content-type" for k in headers):
        headers["Content-Type"] = inferred_content_type
    headers["X-TaskForge-Signature"] = signature

    current_url = validate_callback_url(url, resolver=resolver)
    ctx.logger.info(
        "http_callback_dispatch",
        method=method,
        host=urlparse(current_url).hostname,
        headers=redact_headers(headers),
    )

    client = _build_client(timeout_s, transport)
    try:
        for _hop in range(MAX_REDIRECT_HOPS + 1):
            ctx.check_cancelled()
            response = client.request(method, current_url, content=body_bytes, headers=headers)
            if response.status_code in {301, 302, 303, 307, 308}:
                location = response.headers.get("location")
                if not location:
                    raise PermanentError(
                        f"Redirect status {response.status_code} missing Location header."
                    )
                next_url = urljoin(current_url, location)
                current_url = validate_callback_url(next_url, resolver=resolver)
                continue

            if 200 <= response.status_code < 300:
                return {
                    "status_code": response.status_code,
                    "url": current_url,
                    "body_preview": response.text[:MAX_RESPONSE_PREVIEW_CHARS],
                }
            if 400 <= response.status_code < 500:
                raise PermanentError(
                    f"HTTP callback failed permanently with status {response.status_code}."
                )
            if response.status_code >= 500:
                raise RuntimeError(
                    f"HTTP callback failed with retryable status {response.status_code}."
                )
            raise PermanentError(f"Unexpected HTTP status {response.status_code}.")

        raise PermanentError(f"Exceeded maximum redirect hops ({MAX_REDIRECT_HOPS}).")
    finally:
        client.close()


def register_builtin_tasks() -> None:
    """Register TaskForge built-in tasks idempotently into the global registry."""
    try:
        task(HTTP_CALLBACK_TASK_NAME, queue="default", max_attempts=3, timeout_s=30)(http_callback)
    except DuplicateTaskError:
        pass
