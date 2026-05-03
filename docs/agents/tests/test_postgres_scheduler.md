# `tests/test_postgres_scheduler.py`

This test covers the durable scheduler path rather than provider parsing.

It starts a caller graph against `PostgresScheduler`, lets LangGraph Batch persist a
poll job, replaces the scheduler instance, re-registers the same compiled
graphs, runs due jobs, and verifies the interrupted caller resumes.

The test intentionally uses `InMemorySaver`; it is validating scheduler job
durability across scheduler instances, not full process death with durable
LangGraph checkpoints. A production end-to-end test should pair this scheduler
with a durable LangGraph checkpointer.

The DSN defaults to `postgresql://localhost:5432/postgres` and can be overridden
with `BATCH_BRIDGE_POSTGRES_DSN`.
