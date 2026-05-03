# Agent Documentation

These notes are for future coding agents maintaining LangGraph Batch. They focus on
contracts and runtime assumptions that are not obvious from code alone.

## Project Map

- [`src/langgraph_batch`](src/langgraph_batch/README.md): package architecture and
  provider/core ownership boundaries.
- [`tests`](tests/README.md): executable assumptions and fake provider clients.
- [`examples`](examples/README.md): deployment-oriented examples.
- [`pyproject.toml`](pyproject.md): packaging and optional dependency policy.
- [`langgraph.json`](langgraph.md): repo-level LangGraph deployment smoke config.

## Ecosystem Position

`langgraph-batch` is a LangGraph extension package for provider batch
orchestration. It is not a checkpointer package. Durable resume requires both
LangGraph checkpointers for graph state and a LangGraph Batch scheduler for
poll jobs.

## Key Invariants

- `import langgraph_batch` must not require optional provider SDKs.
- Provider adapters return `None` until batch results are genuinely ready.
- Provider output order must never be trusted; map by `custom_id` or task id.
- Failed resume attempts must not silently remove in-flight batch state.
- Per-request provider failures should resume only that request with an
  out-of-band exception payload.
- Core bridge behavior must run locally without LangGraph Platform SDKs.

Start from the leaf doc for the file you are changing, then work back to this
index when updating cross-module behavior.
