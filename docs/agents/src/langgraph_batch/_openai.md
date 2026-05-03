# `src/langgraph_batch/_openai.py`

This adapter maps OpenAI Chat Completions requests onto OpenAI's Batch API.
`openai` is an optional dependency; keep imports lazy enough that
`import langgraph_batch` works without it.

## Submit Behavior

`OpenAIHandler.submit` builds an in-memory JSONL file and uploads it with
`purpose="batch"`. Each line uses:

- `custom_id`: the zero-based index as a string.
- `method`: `POST`.
- `url`: `/v1/chat/completions`.
- `body`: the original chat completion kwargs.

The uploaded `BytesIO` has a `.name` because file upload clients often inspect
that attribute.

## Poll Behavior

The provider batch is considered ready only when `batch_obj.status ==
"completed"`. Other statuses return `None`, including `validating`,
`in_progress`, `finalizing`, `cancelling`, and `cancelled`.

When ready, the adapter reads `output_file_id` and parses JSONL request output
objects. Result ordering is not trusted. The returned value is a dict keyed by
`custom_id`, because provider output order may differ from input order.

Per-request provider errors are converted into LangGraph Batch out-of-band exception
payloads. Batch-level failure raises `BatchIngestException`.

## Known Limits

The adapter currently reads only `output_file_id`. OpenAI may also write failed
requests to `error_file_id`; if callers depend on full accounting for partial
failure, extend `poll` to read both files and merge by `custom_id`.

The adapter targets Chat Completions only. Do not silently broaden it to
Responses, Embeddings, or Moderations without making endpoint selection explicit
and adding provider-shape tests.

`patch_openai` replaces `client.chat.completions.create`. It only forwards
keyword arguments and strips `NotGiven`; positional-argument compatibility is
not guaranteed.

`patch_openai` accepts `graph_id`, `thread_id`, `poll_interval_seconds`,
`should_submit`, and built-in batch policy arguments. `thread_id` is passed to
`bridge.wait(...)`; use it when the patched client should contribute requests to
a shared bridge queue across caller threads.
