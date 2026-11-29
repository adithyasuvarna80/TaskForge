# TaskForge Core Workspace Rules

- Follow all permanent rules in `AGENTS.md`.
- Keep `backend/forge/` decoupled from `backend/api/` and DRF/HTTP concerns.
- Keep all atomic job-claiming, heartbeat, ack, fail, and lease-reaping SQL statements in `backend/forge/sql.py`.
- Enforce UTC timezone-aware `datetime` objects across models, engine functions, serializers, and tests.
- Never fall back to SQLite in local settings or `pytest` configurations.
