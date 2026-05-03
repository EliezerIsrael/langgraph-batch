# `src/langgraph_batch/_scheduler.py`

This module is the runtime boundary between LangGraph Batch and graph execution.
The core no longer imports `langgraph_sdk` or `langgraph_api`.

## LocalGraphScheduler

`LocalGraphScheduler` runs compiled LangGraph graphs in-process. It is not a
durable scheduler; it loses scheduled poll tasks when the process exits. Treat
it as the local/test runtime.

It owns:

- a graph registry keyed by graph id;
- background poll tasks;
- per graph/thread locks for submit and resume operations.
- a small per graph/thread queue for re-entrant submissions.
- coalescing for queued submit events on the same bridge graph/thread.

Bridge graphs register themselves when constructed. Caller graphs must be
registered explicitly with `register_graph("caller-id", compiled_graph)` and
local graph invocations should include:

```python
{"configurable": {"thread_id": "...", "graph_id": "caller-id"}}
```

## Polling

`schedule_poll` creates an asyncio task, sleeps for the requested delay, then
invokes the bridge graph with `{"event": "poll", ...}`. Scheduled polls run
through the same per graph/thread lock as direct submissions.

When a graph/thread lock is already held, `submit` queues the invocation as a
background task instead of waiting inline. Submit events for the same
graph/thread are coalesced into one graph invocation before the bridge checks
batch policy. This prevents concurrent caller interrupts from creating stale,
overlapping provider batches. This matters for sequential
`bridge.wait(...)` calls inside one LangGraph node: polling batch A resumes the
caller, the caller immediately interrupts again and submits batch B, and batch B
must not mutate the bridge thread before batch A's poll update commits.

Use `drain()` in tests to wait for all scheduled poll/resume/queued-submit work
to finish.

## Replacing the Scheduler

Use `set_scheduler(...)` to install another implementation. A custom scheduler
must provide `submit`, `schedule_poll`, and `resume` async methods with the same
keyword arguments.

For production batch APIs, the replacement scheduler must persist delayed poll
jobs. The bridge graph checkpoint stores in-flight provider batch payloads and
origin metadata; the scheduler only needs to persist enough to wake the bridge
graph later: bridge `graph_id`, bridge `thread_id`, poll input, and next run
time.

`DurableLangGraphBatchScheduler` names that extended production contract:
`setup`, `run_due_jobs`, and `run_until_idle` in addition to the base scheduler
methods.

Do not document `LocalGraphScheduler` as production-safe unless it gains durable
storage and restart recovery.
