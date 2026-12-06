# TaskForge Final Release Checklist

## Repository & CI/CD
- [x] `AGENTS.md` rules respected (`forge` isolated from `api`, SQL centralized in `forge/sql.py`, fencing guards enforced, PostgreSQL 16 everywhere, immutable migrations).
- [x] Production Django settings (`backend/config/settings/prod.py`) validate secret key strength, `ALLOWED_HOSTS`, `CORS_ALLOWED_ORIGINS`, WhiteNoise static storage, HSTS/TLS proxy headers, and `DEBUG=False`.
- [x] Production `deploy/Dockerfile.prod` builds cleanly as non-root `taskforge` user and bakes static files via `collectstatic --noinput`.
- [x] `deploy/compose.prod.yml` isolates PostgreSQL on internal Docker network without public port exposure.
- [x] `deploy/render.yaml` & `deploy/start-api.sh` pin `--workers 1` when `FORGE_MODE=embedded`.
- [x] Cloudflare Pages SPA fallback (`dashboard/public/_redirects`) and build env hook (`npm run build:pages`) configured for `dashboard/dist/dashboard/browser`.
- [x] GitHub Actions CD step triggers `RENDER_DEPLOY_HOOK_URL` strictly on `main` after both `backend` and `frontend` CI checks pass.
- [x] Full automated suites verified: backend `pytest`, `ruff`, `mypy`; Python SDK unit + live integration tests; Angular `prettier`, `ng lint`, Vitest, and production build; all 7 chaos scenarios; real Locust + multi-worker benchmarks recorded in `docs/benchmarks.md`.

## Live Deployment Steps (Pending User Cloud Accounts)
- [ ] Provision **Neon PostgreSQL 16** database and obtain **direct** (non-pooler) `DATABASE_URL` with `?sslmode=require`.
- [ ] Create **Render Web Service** from `deploy/render.yaml` (`FORGE_MODE=embedded`, `WEB_CONCURRENCY=1`, `/healthz` health check, secret env vars configured).
- [ ] Create operator account on Render shell (`python manage.py createsuperuser`).
- [ ] Create **Cloudflare Pages** site connected to GitHub `main` (`dashboard`, `npm run build:pages`, output `dist/dashboard/browser`, `TASKFORGE_API_URL=https://<render-url>`).
- [ ] Set Render `CORS_ALLOWED_ORIGINS` to the live Cloudflare Pages origin and set `RENDER_DEPLOY_HOOK_URL` in GitHub Secrets.
- [ ] Run `python deploy/smoke_test.py --api-url <API_URL> --dashboard-url <DASHBOARD_URL> ...` and update live URLs in `README.md`.
