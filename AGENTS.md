# TaskForge Engineering Rules (AGENTS.md)

These rules are permanent across all phases of TaskForge development. Any agent or contributor modifying this repository must strictly follow them.

## Architecture & Data Integrity
1. **PostgreSQL is the queue.** Never use SQLite, including in tests.
2. **Centralized engine SQL.** All claim, heartbeat, acknowledgement, failure, and reaper SQL belongs in `backend/forge/sql.py`.
3. **Fencing guard on every running-job update.** Every update to a running job must include the fencing guard: `state = 'running' AND attempts = expected_attempt`.
4. **UTC everywhere.** All timestamps must be timezone-aware UTC.
5. **Engine isolation.** `forge` must never import from `api`.
6. **Immutable migrations.** Never edit an existing migration; create a new migration.

## Security & Dependencies
7. **No hardcoded secrets.** Secrets must come from environment variables.
8. **Justify new dependencies.** Explain why a new dependency is necessary before adding it.

## Engineering Workflow & Quality Gates
9. **Test-first engine work.** Write tests before implementing engine functionality.
10. **Minimal diff scope.** Do not modify unrelated files.
11. **Plan before coding.** Always produce a plan and wait for approval before implementation.
12. **Verify before finishing.** Run tests and linting before declaring work complete.
