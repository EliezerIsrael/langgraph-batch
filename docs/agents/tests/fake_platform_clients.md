# `tests/fake_platform_clients.py`

These fakes model provider batch APIs closely enough to catch LangGraph Batch
integration mistakes without network access.

## What They Intentionally Model

Both providers:

- require a real `time.monotonic()` readiness delay;
- return not-ready status before that delay;
- return results after that delay;
- reverse output order to prove callers must map by `custom_id`;
- support per-request failures.

OpenAI fake behavior:

- stores uploaded JSONL files through `files.create`;
- creates batch ids through `batches.create`;
- exposes `status="in_progress"` before readiness and `"completed"` after;
- writes output JSONL objects with `custom_id`, `response`, and `error`.

Anthropic fake behavior:

- creates message batches through `messages.batches.create`;
- exposes `processing_status="in_progress"` before readiness and `"ended"`
  after;
- exposes results through `messages.batches.results`;
- uses Anthropic-style `result.type` values.

## What They Do Not Model

These fakes are not complete SDK emulators. They do not model auth, HTTP errors,
pagination, cancellation timing, rate limits, OpenAI `error_file_id` merging, or
all request parameters. Add only enough behavior to test a concrete LangGraph Batch
assumption.

