# `pyproject.toml`

Packaging uses Hatchling with a `src/` layout.

The distribution name is `langgraph-batch`; the import package is
`langgraph_batch`. Keep those names aligned with user-facing docs and examples.

## Dependency Policy

Core dependencies should be limited to local LangGraph runtime needs. Provider
SDKs belong in optional extras:

- `.[openai]` for OpenAI Batch API support.
- `.[anthropic]` for Anthropic Message Batches support.
- `.[postgres]` for the reference durable scheduler.

If a provider or optional runtime module is imported from
`langgraph_batch.__init__`, it must be lazy so these extras remain optional.

Do not add `langgraph-api` or `langgraph-sdk` as required dependencies for core
bridge behavior. Runtime-specific orchestration belongs behind `_scheduler.py`.

This package is not a LangGraph checkpointer. Use official
`langgraph-checkpoint-*` packages for graph state persistence; scheduler
backends here only persist delayed poll jobs.

## Build Excludes

Tests, examples, and docs are excluded from the wheel. Do not rely on test fake
clients or agent docs at runtime.
