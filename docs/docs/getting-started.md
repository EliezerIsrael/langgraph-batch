---
title: Getting Started
---

# Getting Started

Start with the local example. It runs a real LangGraph graph against a fake
delayed batch provider, so there are no API keys or network calls involved.

Install the package as `langgraph-batch` and import it as `langgraph_batch`.

```bash
uv run python examples/examples/local_graph.py
```

The example demonstrates the minimum local setup:

```python
from langgraph_batch import Bridge, LocalGraphScheduler, register_graph, set_scheduler

scheduler = LocalGraphScheduler()
set_scheduler(scheduler)

bridge = Bridge(
    submit_batch,
    poll_batch,
    graph_id="draft-bridge",
    poll_interval_seconds=0.01,
    max_batch_size=50,
    idle_flush_seconds=5,
)
```

Use `bridge.wait(...)` inside a LangGraph node:

```python
async def node(state):
    result = await bridge.wait(payload, thread_id="shared-provider-queue")
    return {"results": [result]}
```

Compile the caller graph with a checkpointer and register it:

```python
graph = builder.compile(checkpointer=InMemorySaver())
register_graph("my-graph", graph)
```

Local invocations need both a thread id and graph id:

```python
await graph.ainvoke(
    input,
    {"configurable": {"thread_id": "run-1", "graph_id": "my-graph"}},
)
await scheduler.drain()
```

`scheduler.drain()` is mainly for scripts and tests. A long-running service can
let scheduled polls run in the background, or install a custom scheduler with
`set_scheduler(...)`.

`max_batch_size` caps provider batches. `idle_flush_seconds` flushes an
underfilled queue when no new requests arrive, which matters when all caller
graphs are interrupted waiting for batch results.

## Long-Running Batches

The local scheduler is not a durable 24-hour runtime. If the process exits, its
scheduled poll tasks are gone. For real batch APIs, use:

- a durable LangGraph checkpointer for caller graphs;
- a durable checkpointer for bridge graphs;
- a scheduler that persists `graph_id`, `thread_id`, poll input, and next run
  time.

To resume after a restart, a worker re-invokes the bridge graph with the stored
poll input and the same bridge thread id:

```python
await bridge_graph.ainvoke(
    {"event": "poll"},
    {"configurable": {"thread_id": "shared-provider-queue", "graph_id": "bridge-id"}},
)
```

The bridge checkpoint contains the in-flight provider batch payload and the
origin caller task metadata. Once the provider result is ready, LangGraph Batch uses
that metadata to resume the interrupted caller graph.

LangGraph Batch includes `PostgresScheduler` as the reference durable scheduler:

```python
from langgraph_batch import PostgresScheduler, set_scheduler

scheduler = PostgresScheduler("postgresql://localhost:5432/postgres")
await scheduler.setup()
set_scheduler(scheduler)
```

A worker process should register the bridge and caller graphs, then repeatedly
run:

```python
await scheduler.run_due_jobs(limit=50)
```

The scheduler persists poll jobs in PostgreSQL and uses PostgreSQL locks so
multiple workers can safely claim different due jobs.

See [LangGraph Ecosystem](ecosystem.md) for how the scheduler relates to
LangGraph checkpointers, and see the repository README for complete OpenAI,
Anthropic, and custom provider examples.
