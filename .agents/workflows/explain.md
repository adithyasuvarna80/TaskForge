---
description: Generate structured learning notes for a TaskForge feature or subsystem
---

# Explain Workflow

When asked to explain a feature, subsystem, or phase, create or update a markdown note in `docs/learning/` covering:

1. **Feature Overview**
   - What problem the feature solves, where it lives in the codebase, and how data flows end-to-end.

2. **Design Choices & Trade-offs**
   - Why this approach was selected over alternatives (e.g., PostgreSQL `SKIP LOCKED` vs. Redis, fencing tokens, advisory locks, embedded vs. distributed mode).

3. **Failure Cases & Mitigations**
   - What can go wrong (crash mid-job, stale worker wakeup, network/DB outage, split-brain scheduler, duplicate requests, SSRF) and how TaskForge handles or bounds each failure.

4. **Interview Questions**
   - 5–8 realistic systems-design and backend/frontend interview questions grounded in this implementation, with concise model answers referencing actual TaskForge mechanisms.
