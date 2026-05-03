---
title: LangGraph Ecosystem
---

# LangGraph Ecosystem

LangGraph Batch is packaged as `langgraph-batch` and imported as
`langgraph_batch`. Treat it as a LangGraph extension package for provider batch
orchestration.

It is not a checkpointer. LangGraph checkpointers persist graph state,
interrupted tasks, pending writes, and resume metadata. LangGraph Batch uses
that persistence, but it does not replace it.

## Runtime Layers

For long-running provider batches, plan for three separate layers:

- Caller graph checkpointer: keeps the user workflow interrupted and resumable.
- Bridge graph checkpointer: keeps provider batch ids and caller task origins.
- Scheduler backend: keeps delayed poll jobs alive across process restarts.

`PostgresScheduler` only implements the third layer. In production, pair it
with a durable LangGraph checkpointer such as `AsyncPostgresSaver` from
`langgraph-checkpoint-postgres`.

## Package Boundaries

Core `langgraph-batch` should depend only on the local LangGraph runtime.
Provider SDKs and durable backends stay optional:

- `langgraph-batch[openai]` installs OpenAI support.
- `langgraph-batch[anthropic]` installs Anthropic support.
- `langgraph-batch[postgres]` installs the reference durable scheduler.

Do not add `langgraph-api`, `langgraph-sdk`, or LangGraph Platform services as
core runtime dependencies. Local compiled LangGraph graphs are the baseline
execution target.

## Testing Plan

Use local tests for graph-shape assurance: branching, parallel interrupts,
variable numbers of calls, delayed readiness, out-of-order provider results,
and scheduler restarts.

Use provider-contract tests for OpenAI and Anthropic response parsing without
network calls.

Use live-provider tests only as an explicit release gate. They are needed for
full confidence in provider batch behavior, but they should stay opt-in because
real batch APIs can take hours.
