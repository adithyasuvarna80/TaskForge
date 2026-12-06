# Production Environment Checklist

Set these variables in your hosting provider (Render, Fly.io, Kubernetes, etc.) — **never** commit real secrets to GitHub.

| Variable | Required | Example / Production Value | Notes |
| --- | --- | --- | --- |
| `DJANGO_SETTINGS_MODULE` | Yes | `config.settings.prod` | Enforces `DEBUG=False`, HSTS, secure cookies, and secret checks. |
| `DJANGO_SECRET_KEY` | Yes | `python -c "import secrets; print(secrets.token_urlsafe(48))"` | Must be >= 32 random chars and must not contain dev markers (`local-dev`, `insecure`, etc.). |
| `DATABASE_URL` | Yes | `postgresql://user:pass@ep-...aws.neon.tech/neondb?sslmode=require` | Prefer **direct** (non-pooler) Neon connection string so `pg_try_advisory_lock` works cleanly. |
| `ALLOWED_HOSTS` | Yes | `taskforge-api.onrender.com` | Comma-separated hostnames accepted by Django. |
| `CORS_ALLOWED_ORIGINS` | Yes | `https://taskforge-dashboard.pages.dev` | Origin URL of the hosted Angular dashboard (`https://...`, no trailing slash). |
| `FORGE_MODE` | Yes | `embedded` or `distributed` | Use `embedded` on single-service hosting (Render) with `--workers 1`; `distributed` when running dedicated workers. |
| `WEB_CONCURRENCY` | Embedded=`1` | `1` | Embedded mode must strictly stay at `1` Uvicorn worker process. |
| `TASKFORGE_ENABLE_DEMO` | Optional | `true` (demo) / `false` (private prod) | Enables `Try Read-Only Live Demo` & `Run Demo Burst` when `true`. |
| `TASKFORGE_WEBHOOK_SECRET` | If using `http_callback` | `python -c "import secrets; print(secrets.token_hex(32))"` | HMAC-SHA256 signing key for `X-TaskForge-Signature`. |
| `LOG_JSON` | Optional | `true` | Defaults to `true` when `DJANGO_SETTINGS_MODULE` is not `.dev`. |
| `LOG_LEVEL` | Optional | `INFO` | `INFO` or `WARNING`. |
| `SENTRY_DSN` | Recommended | `https://...@o0.ingest.sentry.io/...` | Enables scrubbed API & unexpected worker exception capture (`send_default_pii=False`). |
| `SENTRY_ENVIRONMENT` | Optional | `production` | Environment tag on Sentry events. |
| `SENTRY_TRACES_SAMPLE_RATE` | Optional | `0.05` | Bounded sampling rate `[0.0, 1.0]`. |
| `SECURE_SSL_REDIRECT` | Optional | `true` | Redirects non-HTTPS requests cleanly behind TLS proxy. |
| `DB_CONN_MAX_AGE` | Optional | `60` | Persistent connection reuse seconds (`0` closes after each request). |
