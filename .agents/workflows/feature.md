---
description: Standard workflow for implementing a new TaskForge feature safely and reproducibly
---

# Feature Workflow

Follow these steps in order for every feature:

1. **Acceptance Criteria**
   - Define clear, testable acceptance criteria, edge cases, and non-goals.
   - Verify alignment with `AGENTS.md` and `docs/architecture.md`.

2. **Implementation Plan**
   - List affected files, database migrations, API contracts, and new dependencies (with justification).
   - Present the plan and wait for explicit approval before modifying application code.

3. **Tests First**
   - Write unit and/or integration tests (against real PostgreSQL) covering expected behavior and failure modes before implementing engine logic.

4. **Implementation**
   - Implement the minimal, clean changes required to satisfy the acceptance criteria.
   - Keep `forge` isolated from `api`, place claim/heartbeat/ack/fail/reaper SQL in `backend/forge/sql.py`, and include fencing guards (`state = 'running' AND attempts = expected_attempt`).

5. **Documentation**
   - Update relevant docs (`docs/architecture.md`, `docs/decisions.md`, `README.md`, or inline docstrings) as needed.

6. **Verification & Walkthrough**
   - Run the test suite and linters (`ruff`, `mypy`, `pytest`, frontend lint/build as applicable).
   - Provide a concise walkthrough summarizing changes, verified test outputs, and any remaining limitations.
