---
title: Examples
---

# Examples

## Local Fake Provider

The complete local example lives at `examples/examples/local_graph.py`.

```bash
uv run python examples/examples/local_graph.py
```

It covers the default local runtime, a custom `Bridge`, delayed provider
readiness, shared bridge queues, and two parallel graph nodes batched into one
provider request.

## OpenAI

Use `patch_openai(...)` when you want existing
`client.chat.completions.create(...)` calls to go through OpenAI's Batch API.

```python
client = patch_openai(
    AsyncOpenAI(),
    graph_id="openai-langgraph-batch",
    thread_id="shared-openai-batch-queue",
    poll_interval_seconds=30,
)
```

The patched client must be created somewhere stable, not inside a node body.
Caller graphs still need a checkpointer and `register_graph(...)`.

## Anthropic

Use `AnthropicBridge(...)` directly:

```python
anthropic_bridge = AnthropicBridge(
    AsyncAnthropic(),
    graph_id="anthropic-langgraph-batch",
)

message = await anthropic_bridge.wait(
    {
        "model": "claude-3-5-haiku-latest",
        "max_tokens": 256,
        "messages": state["messages"],
    },
    thread_id="shared-anthropic-batch-queue",
)
```

## Queue Choice

Do not skip the queue decision:

- omit `thread_id` to isolate each caller thread;
- pass a shared `thread_id` to batch calls across caller threads.

For cost-oriented provider batching, shared queues are usually the intended
choice. For correctness-sensitive workflows where runs must not mix, keep the
default isolated queue.

## Batch Size and Flush Timing

For normal batching, set a real cap plus a partial-batch flush window:

```python
bridge = Bridge(
    submit_batch,
    poll_batch,
    max_batch_size=100,
    idle_flush_seconds=5,
    max_wait_seconds=30,
)
```

`max_batch_size` limits each provider batch. `idle_flush_seconds` handles the
common case where every caller graph is interrupted and no more requests are
arriving. `max_wait_seconds` bounds latency for the oldest queued request.

Flushes are scheduled through the installed scheduler, so the PostgreSQL
scheduler persists them the same way it persists poll jobs.

## Durable Resume Shape

For provider batches that may run for hours, treat polling as a durable job:

```python
await jobs.insert(
    graph_id="openai-langgraph-batch",
    thread_id="shared-openai-batch-queue",
    input={"event": "poll"},
    run_at=now() + poll_interval_seconds,
)
```

When the job is due, invoke the bridge graph on that same thread. The bridge
checkpoint carries the provider batch id and caller task origins; the job queue
only needs enough information to wake the bridge graph up again.

With the reference PostgreSQL backend:

```python
scheduler = PostgresScheduler("postgresql://localhost:5432/postgres")
await scheduler.setup()
set_scheduler(scheduler)

while True:
    claimed = await scheduler.run_due_jobs(limit=50)
    if claimed == 0:
        await asyncio.sleep(5)
```

`PostgresScheduler` stores the job rows, claims them with row locks, and guards
graph/thread execution with advisory locks. Claimed jobs have a lease timeout,
so a crashed worker does not leave a poll job stuck in `running` forever.
