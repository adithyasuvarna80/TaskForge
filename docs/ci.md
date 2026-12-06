# Continuous Integration & Deployment (GitHub Actions)

TaskForge enforces automated quality checks in [ci.yml](../.github/workflows/ci.yml) on every push and pull request targeting `main`, and triggers production deployment only after all CI gates pass on pushes to `main`.

## Pipeline Jobs

### 1. `backend` (Ubuntu, Python 3.12, PostgreSQL 16 service)
- Provisions a real `postgres:16-alpine` service container with `pg_isready` health checks (SQLite is never used).
- Installs dependencies from `backend/pyproject.toml` (`pip install -e ".[dev]"`).
- Runs required checks:
  - `ruff check .` (linting)
  - `ruff format --check .` (formatting)
  - `mypy .` (strict type checking with `django-stubs` and `djangorestframework-stubs`)
  - `pytest` (unit + PostgreSQL integration tests)

### 2. `frontend` (Ubuntu, Node.js pinned via `dashboard/.nvmrc`)
- Installs exact locked packages using `npm ci` against `dashboard/package-lock.json`.
- Runs required checks:
  - `npm run lint` (`angular-eslint`)
  - `npm run format:check` (`prettier --check .`)
  - `npm test -- --watch=false` (Angular unit tests)
  - `npm run build` (Angular production build)

### 3. `deploy` (`main` push only, blocked on CI failures)
- Depends strictly on `needs: [backend, frontend]` and `if: github.ref == 'refs/heads/main' && github.event_name == 'push'`.
- Reads `${{ secrets.RENDER_DEPLOY_HOOK_URL }}` silently (`curl -fsS -X POST ... > /dev/null`) without ever printing secrets in workflow logs.
- Automatically skipped if `RENDER_DEPLOY_HOOK_URL` is not yet configured in GitHub Repository Secrets.
- Cloudflare Pages builds directly on `main` pushes (or via Cloudflare's GitHub integration) using root directory `dashboard`, build command `npm run build:pages`, and output directory `dist/dashboard/browser`.

## GitHub Repository Settings

1. Configure **Settings → Branches → Branch protection rules** on `main` requiring both CI status checks (`Backend ...` and `Frontend ...`) before merging.
2. Under **Settings → Secrets and variables → Actions**, add:
   - `RENDER_DEPLOY_HOOK_URL`: Render Web Service deploy hook URL.
3. For rollback steps, see [deploy/ROLLBACK.md](../deploy/ROLLBACK.md).
