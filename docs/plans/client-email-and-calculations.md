# Planned Extension: Official Client Email & Concurrent Calculation Tasks

> **Status:** Deferred until after Phase 8 (Deployment & Documentation).

## Goal

Turn TaskForge into an end-to-end production background runner capable of executing real concurrent financial/statistical calculations and sending official client emails over SMTP (with retries, backoff, attempt history, and Dead Letter replay).

---

## Architecture & Scope

### 1. New Task App (`backend/client_tasks/` — isolated from `forge/` & `api/`)
- **`send_client_email` (`queue="emails"`, `max_attempts=5`)**
  - Inputs: `to` (address or list), `subject`, `body`, optional `html_body`, `cc`, `reply_to`.
  - Validation: Raises `PermanentError` on missing fields or invalid email addresses (sent directly to DLQ without wasting retries).
  - Delivery: Uses Django `EmailMultiAlternatives` backed by configurable SMTP settings from environment variables. Transient `SMTPException` / network socket errors raise normal exceptions so TaskForge retries with exponential backoff.
  - Security: Never logs SMTP credentials or raw email body contents in `structlog` or Sentry.
- **`run_calculation` (`queue="default"`, `max_attempts=3`)**
  - Operations:
    - `invoice`: Line-item totals, discounts, tax rates, grand total breakdown.
    - `stats`: Count, sum, min, max, mean, median, p95, standard deviation over numeric inputs.
    - `amortization`: Monthly payment, principal/interest breakdown, and schedule summary.
  - Optional chaining: Accepts optional `notify_email` (`{"to": "...", "subject": "..."}`) to automatically call `forge.enqueue.enqueue("send_client_email", ...)` once the calculation succeeds.
  - Output: Persists structured calculation results in `Job.result` for inspection on the Job Detail page.

### 2. Environment-Driven SMTP Config (`backend/config/settings/base.py`, `.env.example`)
- Read `EMAIL_BACKEND`, `EMAIL_HOST`, `EMAIL_PORT`, `EMAIL_HOST_USER`, `EMAIL_HOST_PASSWORD`, `EMAIL_USE_TLS`, `EMAIL_TIMEOUT`, and `DEFAULT_FROM_EMAIL` strictly from environment variables (works with Gmail App Password, Google Workspace, Microsoft 365, Resend SMTP, or Amazon SES SMTP with zero code changes).
- Zero new Python dependencies required (`django.core.mail` + standard library `smtplib` / `statistics` / `decimal`).

### 3. Angular Dashboard Job Submission (`dashboard/`)
- Add `enqueueJob()` to `dashboard/src/app/core/api.service.ts`.
- Add a **New Job** modal on the Jobs page (enabled for operator accounts; disabled with tooltip for read-only demo accounts) with quick presets for **Send Client Email** and **Run Calculation**.

### 4. Verification
- Unit and PostgreSQL integration tests for email validation/delivery/retry handling, decimal/statistical calculations, chained calculation -> email jobs, and Angular Vitest specs for `enqueueJob` / New Job dialog.
- Verify with `ruff`, `mypy`, `pytest`, `prettier --check`, `ng lint`, `ng test`, and `ng build`.
