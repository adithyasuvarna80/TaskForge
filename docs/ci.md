# Continuous Integration (GitHub Actions)

TaskForge enforces automated quality checks in [ci.yml](../.github/workflows/ci.yml) on every push and pull request targeting `main`. No automatic deployment runs from CI yet.

## Pipeline Jobs

### 1. `backend` (Ubuntu, Python 3.12, PostgreSQL 16 service)
- Provisions a real `postgres:16-alpine` service container with `pg_isready` health checks (SQLite is never used).
- Installs dependencies from `backend/pyproject.toml` (`pip install -e ".[dev]"`).
- Runs required failing checks:
  - `ruff check .` (linting)
  - `ruff format --check .` (formatting)
  - `mypy .` (strict type checking with `django-stubs` and `djangorestframework-stubs`)
  - `pytest` (unit + PostgreSQL integration tests)

### 2. `frontend` (Ubuntu, Node.js pinned via `dashboard/.nvmrc`)
- Installs exact locked packages using `npm ci` against `dashboard/package-lock.json`.
- Runs required failing checks:
  - `npm run lint` (`angular-eslint`)
  - `npm run format:check` (`prettier --check .`)
  - `npm test -- --watch=false` (Angular unit tests)
  - `npm run build` (Angular production build)

## Running CI Checks Locally

### Backend (inside Docker Compose)
```bash
docker compose up -d --build
docker compose exec -T api ruff check .
docker compose exec -T api ruff format --check .
docker compose exec -T api mypy .
docker compose exec -T api pytest
```

### Frontend (Node 24.15.0)
```bash
cd dashboard
npm ci
npm run lint
npm run format:check
npm test -- --watch=false
npm run build
```

## Remote GitHub Configuration

1. Push the repository (including `.github/workflows/ci.yml`, `dashboard/.nvmrc`, and `dashboard/package-lock.json`) to GitHub (`git push -u origin main`).
2. In the GitHub repository **Settings → Actions → General**, ensure GitHub Actions are enabled.
3. (Recommended) Under **Settings → Branches → Branch protection rules** for `main`, enable **Require status checks to pass before merging** and select:
   - `Backend (Lint, Typecheck, Pytest + PostgreSQL 16)`
   - `Frontend (ESLint, Prettier, Angular Production Build)`
4. No repository secrets are required for Phase 1 CI; test credentials in `ci.yml` apply only to the ephemeral CI PostgreSQL service container.
