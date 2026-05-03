# `src/langgraph_batch/_postgres.py`

This module owns the reference durable scheduler implementation.

`PostgresScheduler` is optional and must keep `psycopg` imports lazy so
`import langgraph_batch` works without installing the `postgres` extra.

## Scheduler State

The scheduler persists delayed poll jobs in a PostgreSQL table. Job rows store:

- bridge graph id;
- bridge thread id;
- graph input, usually `{"event": "poll"}`;
- next run time;
- status, attempts, lock owner, and last error.

The table intentionally does not duplicate provider batch payloads or caller
origins. Those live in the durable bridge graph checkpoint. The scheduler's job
is to wake the right bridge graph thread.

## Claiming

`run_due_jobs` claims pending due rows using `FOR UPDATE SKIP LOCKED`, marks
them `running`, invokes the graph, then deletes successful jobs. Failed jobs are
returned to `pending` with a retry delay.

Due submit jobs for the same bridge graph/thread are coalesced into one graph
invocation. This matches the local scheduler and avoids stale overlapping batch
creation when many caller tasks enqueue at once.

Running jobs carry `lock_expires_at`. If a worker dies after claiming a row,
another worker can reclaim it after the lease expires.

## Graph/Thread Serialization

Graph invocations are serialized by `(graph_id, thread_id)` with both:

- an in-process `asyncio.Lock`;
- a PostgreSQL advisory lock for cross-process workers.

If `submit` is called re-entrantly for a graph/thread that is already active in
this process, it persists an immediate job instead of blocking inline. This
preserves the local scheduler behavior needed for sequential `bridge.wait(...)`
calls inside one resumed LangGraph node.

`flush` jobs are stored in the same table as `poll` jobs. A flush job wakes a
bridge queue to submit an underfilled batch after idle or max-wait policy
timers expire.

## Test Coverage

`tests/test_postgres_scheduler.py` exercises the practical restart path: start a
flow, persist the poll job, replace the scheduler instance, re-register graphs,
run due jobs, and verify the interrupted caller resumes.
