# `pyproject.toml`

Packaging uses Hatchling with a `src/` layout.

## Dependency Policy

Core dependencies should be limited to local LangGraph runtime needs. Provider
SDKs belong in optional extras:

- `.[openai]` for OpenAI Batch API support.
- `.[anthropic]` for Anthropic Message Batches support.
- `.[postgres]` for the reference durable scheduler.

If a provider or optional runtime module is imported from
`batch_bridge.__init__`, it must be lazy so these extras remain optional.

Do not add `langgraph-api` or `langgraph-sdk` as required dependencies for core
bridge behavior. Runtime-specific orchestration belongs behind `_scheduler.py`.

## Build Excludes

Tests, examples, and docs are excluded from the wheel. Do not rely on test fake
clients or agent docs at runtime.
