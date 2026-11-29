"""Centralized PostgreSQL SQL statements for TaskForge.

All atomic claim, heartbeat, acknowledgement, failure, and lease-reaper SQL
belongs in this module. Every update to a running job must enforce the
fencing guard: `state = 'running' AND attempts = expected_attempt`.
"""
