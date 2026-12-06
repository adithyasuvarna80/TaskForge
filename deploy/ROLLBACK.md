# TaskForge Rollback Procedures

## 1. Backend Application Rollback (Render / Docker)

1. **Application code rollback:**
   - In Render Dashboard → **taskforge-api → Events**, select the last known-good deploy and click **Rollback to this deploy** (or `git revert <commit>` and push to `main` after verifying CI passes).
2. **Database migrations (`backend/forge/migrations/`):**
   - TaskForge enforces **immutable forward-only migrations** (`AGENTS.md` Rule 6). Never edit or delete a previously applied migration.
   - If a schema migration must be rolled back before code rollback:
     ```bash
     python manage.py migrate forge <previous_migration_number>
     ```
   - Alternatively, use **Neon branching / point-in-time recovery (PITR)** to restore PostgreSQL cleanly prior to a destructive deployment.

---

## 2. Dashboard Rollback (Cloudflare Pages)

1. Open Cloudflare Dashboard → **Workers & Pages → taskforge-dashboard → Deployments**.
2. Locate the previous passing deployment and click **Rollback to this deployment** (instant zero-rebuild atomic DNS/edge switch).
3. If `CORS_ALLOWED_ORIGINS` changed in Render during the roll-forward, confirm the previous Pages origin remains listed.

---

## 3. Emergency Queue Stabilization

- Pause noisy queues via `POST /api/v1/queues/{queue_name}/pause` (or UI **Queues → Pause**) without stopping the API or workers.
- For `FORGE_MODE=embedded`, ensure `WEB_CONCURRENCY` remains strictly `1` after any configuration rollback so duplicate in-process worker threads are never spawned.
