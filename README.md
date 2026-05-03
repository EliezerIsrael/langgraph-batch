# LangGraph Batch

LangGraph Batch lets a LangGraph application call batch APIs from ordinary graph
nodes. A node awaits one request, LangGraph Batch interrupts the graph, submits the
request through a batch provider, polls until the provider is ready, and resumes
the interrupted node with the matching result.

The goal is to keep agent code shaped like normal async model calls while still
using lower-cost batch APIs.

## Relationship to LangGraph

LangGraph Batch is a LangGraph extension package, not a checkpoint backend and
not a LangGraph Platform dependency. It runs against local compiled LangGraph
graphs and uses LangGraph interrupts to suspend and resume caller tasks.

Keep these layers separate:

- LangGraph checkpointers persist graph state and interrupted tasks.
- LangGraph Batch bridge graphs coordinate provider batch submission and
  polling.
- LangGraph Batch schedulers decide where delayed poll work runs and, in
  production, persist that work outside the process.

Use the official `langgraph-checkpoint-*` packages for graph persistence. Use
`langgraph-batch[postgres]` when you also need PostgreSQL-backed poll jobs.

## Installation

When published, install the base package with:

```bash
pip install langgraph-batch
```

From this checkout, install it editable:

```bash
pip install -e .
```

Install provider extras when you want the built-in adapters:

```bash
pip install -e ".[openai]"
pip install -e ".[anthropic]"
```

Install the reference durable scheduler when you want PostgreSQL-backed poll
jobs:

```bash
pip install -e ".[postgres]"
```

For local development and tests:

```bash
uv sync --all-extras --dev
uv run pytest
```

## Quick Start

Run the local example first. It uses a fake delayed provider, so it needs no API
keys and makes no network calls.

```bash
uv run python examples/examples/local_graph.py
```

Expected output is a list with two drafts and one provider batch:

```text
['title draft about batch APIs', 'summary draft about batch APIs']
provider batches submitted: 1
```

The important pieces are:

```python
from langgraph_batch import Bridge, LocalGraphScheduler, register_graph, set_scheduler

scheduler = LocalGraphScheduler()
set_scheduler(scheduler)

bridge = Bridge(
    submit_batch,
    poll_batch,
    graph_id="draft-bridge",
    poll_interval_seconds=0.01,
    should_submit=lambda tasks, _last_submit: len(tasks) >= 2,
)
```

Inside a LangGraph node, call `bridge.wait(...)`:

```python
async def title(state):
    result = await bridge.wait(
        {"kind": "title", "topic": state["topic"]},
        thread_id="shared-draft-queue",
    )
    return {"drafts": [result]}
```

Then compile and register the caller graph:

```python
graph = builder.compile(checkpointer=InMemorySaver())
register_graph("draft-graph", graph)

await graph.ainvoke(
    {"topic": "batch APIs", "drafts": []},
    {"configurable": {"thread_id": "run-1", "graph_id": "draft-graph"}},
)
await scheduler.drain()
```

Local caller configs must include `configurable["thread_id"]` and
`configurable["graph_id"]`. The checkpointer is required because LangGraph Batch
uses LangGraph interrupts.

## OpenAI Chat Completions

`patch_openai(...)` replaces `client.chat.completions.create(...)` with a
LangGraph Batch-backed implementation. It currently targets OpenAI's
`/v1/chat/completions` batch endpoint.

```python
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import StateGraph
from openai import AsyncOpenAI
from typing_extensions import Annotated, TypedDict

from langgraph_batch import patch_openai, register_graph

client = patch_openai(
    AsyncOpenAI(),
    graph_id="openai-langgraph-batch",
    thread_id="shared-openai-batch-queue",
    poll_interval_seconds=30,
)


class State(TypedDict):
    messages: Annotated[list[dict], lambda left, right: left + right]


async def call_model(state: State):
    completion = await client.chat.completions.create(
        model="gpt-4o-mini",
        messages=state["messages"],
    )
    return {"messages": [completion.choices[0].message.model_dump()]}


graph = (
    StateGraph(State)
    .add_node(call_model)
    .add_edge("__start__", "call_model")
    .compile(checkpointer=InMemorySaver())
)
register_graph("chat-graph", graph)
```

Run local graphs with:

```python
await graph.ainvoke(
    {"messages": [{"role": "user", "content": "Write one sentence."}]},
    {"configurable": {"thread_id": "chat-1", "graph_id": "chat-graph"}},
)
```

## Anthropic Message Batches

Use `AnthropicBridge(...)` directly and call `bridge.wait(...)` from graph
nodes.

```python
from anthropic import AsyncAnthropic
from langgraph_batch import AnthropicBridge

anthropic_bridge = AnthropicBridge(
    AsyncAnthropic(),
    graph_id="anthropic-langgraph-batch",
    poll_interval_seconds=30,
)


async def call_anthropic(state):
    message = await anthropic_bridge.wait(
        {
            "model": "claude-3-5-haiku-latest",
            "max_tokens": 256,
            "messages": state["messages"],
        },
        thread_id="shared-anthropic-batch-queue",
    )
    return {"messages": [message]}
```

Register and invoke the caller graph the same way as the OpenAI example.

## Custom Providers

`Bridge` only needs two async functions:

```python
async def submit_batch(items: list[dict]) -> str:
    ...


async def poll_batch(batch_id: str) -> dict[str, object] | None:
    ...
```

`submit_batch` receives the raw items passed to `bridge.wait(...)` and returns a
provider payload, usually a batch id.

`poll_batch` receives that payload and returns:

- `None` when the provider batch is not ready.
- A mapping of result keys to results. Keys can be string indexes (`"0"`,
  `"1"`, ...) or LangGraph task ids.
- A sequence of results, matched by order. Prefer mappings when the provider can
  return results out of order.
- A `BatchIngestException` from `langgraph_batch.errors` when the whole provider
  batch failed.

LangGraph Batch maps provider results back to the interrupted LangGraph tasks and
resumes the caller graph.

## Queue Threads

By default, `bridge.wait(...)` derives a bridge queue from the bridge id and the
caller thread id. That isolates independent LangGraph runs and avoids accidental
cross-run contamination.

Pass an explicit `thread_id` to share a queue:

```python
await bridge.wait(payload, thread_id="shared-provider-queue")
```

Shared queues are what you want when many caller threads should contribute to
the same provider batch. Isolated queues are better when each caller run must be
batched independently.

## Submission Timing

Use the built-in batch policy for normal provider batching:

```python
bridge = Bridge(
    submit_batch,
    poll_batch,
    max_batch_size=50,
    idle_flush_seconds=5,
    max_wait_seconds=30,
)
```

This submits as soon as 50 requests are queued. If the queue is underfilled
because all caller graphs are interrupted waiting for results, a scheduled
`flush` event submits the partial batch after 5 seconds of queue idleness or
after the oldest request has waited 30 seconds.

`max_batch_size` is a real cap, not just a trigger. If more than 50 requests are
queued, LangGraph Batch submits the first 50 and leaves the rest queued for the
next batch.

For unusual policies, `should_submit(tasks, last_submit_time)` can still decide
when queued tasks become a provider batch. It can be sync or async, but it
cannot be combined with the built-in batch policy arguments.

If no built-in policy and no custom `should_submit` are provided, LangGraph
Batch submits the first queued task immediately and then waits at least 60
seconds between later submissions on the same bridge thread.

## Local Runtime

LangGraph Batch does not require LangGraph Platform. The default scheduler runs
registered compiled graphs in-process:

- `register_graph("graph-id", graph)` registers caller graphs.
- `set_scheduler(...)` installs a custom scheduler.
- `LocalGraphScheduler.drain()` is useful in tests and scripts because it waits
  for delayed polls and queued resumes to finish.

For production services, keep the process alive long enough for scheduled polls
to run, or provide a scheduler that maps `submit`, `schedule_poll`, and `resume`
to your runtime.

## PostgreSQL Scheduler

`PostgresScheduler` is the reference durable scheduler. It stores delayed poll
jobs in PostgreSQL, claims due jobs with `FOR UPDATE SKIP LOCKED`, and uses
PostgreSQL advisory locks to avoid concurrent mutation of the same graph/thread
from multiple workers.

```python
from langgraph_batch import PostgresScheduler, register_graph, set_scheduler

scheduler = PostgresScheduler(
    "postgresql://localhost:5432/postgres",
    table_name="langgraph_batch_scheduler_jobs",
)
await scheduler.setup()
set_scheduler(scheduler)

register_graph("openai-langgraph-batch", bridge)
register_graph("chat-graph", graph)
```

Run due poll jobs from a worker:

```python
while True:
    claimed = await scheduler.run_due_jobs(limit=50)
    if claimed == 0:
        await asyncio.sleep(5)
```

`run_due_jobs(...)` deletes jobs after successful graph invocation. If graph
invocation fails, the job returns to `pending` with a retry delay. If a provider
batch is still not ready, the bridge graph schedules a new future poll job.
Claimed jobs also have a lease timeout; if a worker dies while a job is
`running`, another worker can reclaim it after the lease expires.

## Resuming After Long Batch Jobs

Real provider batches can take hours. Do not rely on `LocalGraphScheduler` plus
`InMemorySaver` for that. They are useful for local development, tests, and
short scripts, but they do not survive process restarts.

For a production flow that may sleep for 24 hours, you need three durable
pieces:

1. A durable checkpointer for every caller graph.
2. A durable checkpointer for every `Bridge(...)` graph.
3. A durable scheduler that can recreate pending poll jobs after process
   restart.

The resume path is:

1. A caller graph hits `bridge.wait(...)` and interrupts.
2. LangGraph Batch records the caller graph id, caller thread id, and LangGraph task
   id in the bridge graph's in-flight state.
3. The bridge graph submits the provider batch and schedules a future poll for
   the same bridge graph id and bridge thread id.
4. A later worker invokes the bridge graph with `{"event": "poll"}` and the same
   `configurable["thread_id"]`.
5. If the provider batch is ready, LangGraph Batch resumes the original caller
   graph by graph id, thread id, and task id.

That means a durable scheduler must persist at least:

- `graph_id`: the bridge graph id, for example `"openai-langgraph-batch"`;
- `thread_id`: the bridge thread id, for example
  `"shared-openai-batch-queue"`;
- `run_at`: when to poll next.

The bridge checkpoint stores the provider batch payload and origin metadata, so
the scheduler does not need to duplicate those details. It just needs to invoke
the bridge graph's poll event on the right thread.

A scheduler implementation follows the `DurableLangGraphBatchScheduler` protocol:

```python
class DurableLangGraphBatchScheduler:
    async def setup(self):
        ...

    async def submit(self, *, graph_id, thread_id, input):
        ...

    async def schedule_poll(self, *, graph_id, thread_id, input, after_seconds):
        ...

    async def resume(self, *, graph_id, thread_id, task_resumes):
        ...

    async def run_due_jobs(self, *, limit=100) -> int:
        ...
```

`PostgresScheduler` implements this protocol. Your worker loop calls
`run_due_jobs(...)`. Use idempotent job claiming and retries: if polling fails
before the in-flight batch is removed from bridge state, a later poll can safely
try again.

Two common failure modes to avoid:

- If only the caller graph is durable, the caller remains interrupted but no
  poller knows to resume it.
- If only the poll job is durable, the bridge can wake up but has lost the
  in-flight provider batch state.

## Current Scope

- OpenAI support covers chat completions through the Batch API.
- Anthropic support covers Message Batches.
- Local execution is tested with branching LangGraph graphs, parallel
  interrupts, delayed provider readiness, out-of-order provider results, and
  variable numbers of calls per run.
- Production durability requires a durable checkpointer and a durable scheduler;
  `PostgresScheduler` is the reference durable scheduler, while the bundled
  `LocalGraphScheduler` is intentionally local-only.

## License

MIT
