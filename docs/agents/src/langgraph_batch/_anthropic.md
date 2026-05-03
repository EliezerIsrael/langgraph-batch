# `src/langgraph_batch/_anthropic.py`

This adapter maps Anthropic Messages requests onto Anthropic Message Batches.
`anthropic` is an optional dependency; keep imports lazy enough that
`import langgraph_batch` works without it.

## Submit Behavior

`AnthropicHandler.submit` calls `client.messages.batches.create` with a
`requests` list. Each request uses:

- `custom_id`: the zero-based index as a string.
- `params`: the original Messages API payload.

The adapter intentionally returns only the provider batch id. LangGraph Batch stores
origin metadata separately in its own in-flight state.

## Poll Behavior

Anthropic exposes readiness through `processing_status`. The adapter treats
anything except `"ended"` as not ready and returns `None`.

When ended, it reads `client.messages.batches.results(batch_id)`. The helper
accepts either an async iterable, a sync iterable, or an awaitable resolving to
an iterable because SDK/test double result shapes may differ.

Results are returned as a dict keyed by `custom_id`. `result.type ==
"succeeded"` maps to the `message` payload. Every other result type is converted
into a LangGraph Batch out-of-band exception payload.

## Known Limits

`AnthropicHandler.coerce_response` is currently identity. If a future SDK type
needs object reconstruction, add it here and test without making the package
require `anthropic` at import time.

The `MessageInputs` TypedDict is intentionally narrower than the full Anthropic
Messages surface. Add fields as needed, but prefer preserving passthrough
semantics rather than interpreting request content in this adapter.

`AnthropicBridge` forwards `poll_interval_seconds`, `should_submit`, and
built-in batch policy arguments to the core `Bridge`. Shared queue behavior is
selected at call sites via `anthropic_bridge.wait(..., thread_id=...)`.
