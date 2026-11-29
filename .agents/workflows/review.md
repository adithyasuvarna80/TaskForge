---
description: Conduct a thorough code, security, and reliability review before making any edits
---

# Review Workflow

1. **Inspect Without Modifying**
   - Read the target files, tests, migrations, and related `AGENTS.md` constraints.
   - Do **not** edit any files during the review pass.

2. **Identify Issues Categorized by Severity**
   - **Critical**: Correctness bugs, missing fencing guards, SQLite usage, SQL injection/SSRF, secret exposure, broken migrations, or unauthorized access.
   - **High**: Concurrency/race conditions, missing indexes, N+1 queries, swallowed exceptions, boundary violations (`forge` importing `api`).
   - **Medium**: Missing test coverage, inconsistent error handling, performance bottlenecks, incomplete validation.
   - **Low**: Readability, naming, typing improvements, minor documentation gaps.

3. **Report & Wait for Approval**
   - Present every finding with exact file paths, line references, reproduction/risk explanation, and a concrete fix recommendation.
   - Wait for user approval before applying fixes.
