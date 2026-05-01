# `src/batch_bridge/_base.py`

This is the runtime core. Provider adapters should stay thin and adapt external
batch APIs into the two-function contract here:

- `submit(list[item]) -> batch_payload`
- `poll(batch_payload) -> None | mapping | sequence | exception`

`Bridge(...)` returns a compiled LangGraph graph, not a conventional instance of
`Bridge`. The unusual `__new__` construction is intentional because the public
object needs to behave like a compiled graph while carrying `wait(...)`.

## Execution Model

The application graph calls `CompiledBridge.wait(item)`, which delegates to the
module-level `wait`. That function:

1. Reads LangGraph runtime config for the current assistant, thread, and task.
2. Calls `interrupt(task)` with the item and origin metadata.
3. On `GraphInterrupt`, enqueues a run on the bridge graph.
4. Re-raises the interrupt so the caller remains suspended.

The bridge graph receives events:

- `submit`: add a task to the queue and maybe create a provider batch.
- `poll`: poll in-flight provider batches and maybe resume original callers.

## State Reducers

`tasks` and `in_flight` are reducer-backed state fields. Their reducers accept
both single values and lists because LangGraph updates can arrive in either
shape. The string sentinel `"__clear__"` clears queued tasks after successful
submission. Do not use that sentinel as user task data.

`RemoveBatch` exists because removing one in-flight batch must be expressed as a
reducer update, not by replacing state wholesale.

## Submit Timing

The default `should_submit` is `_submit_after_minute`. It submits immediately
when `last_submit_time is None`; this avoids stranding the first task forever.
After that, it waits at least 60 seconds between submissions to reduce provider
rate-limit pressure.

Custom `should_submit` callbacks may be sync or async. They receive queued
`QueueItem` objects, not raw task payloads, so they can inspect origin metadata
if needed.

## Poll Results

`poll` may return:

- `None`: provider batch is not ready; keep polling.
- `Mapping`: preferred shape. Keys may be custom indexes like `"0"` or original
  LangGraph task ids.
- `Sequence`: legacy fallback. Results are matched by position and are only safe
  if the provider preserves order.
- `Exception`: converted into one resumable exception payload per origin.

`_map_results_to_origins` deliberately treats missing mapping entries as
per-task exceptions rather than dropping callers. This is safer than silent
partial resumption.

## Failure Semantics

Resume calls are awaited without `return_exceptions=True`. If resuming original
callers fails, polling fails and the in-flight batch is not removed. This can
lead to duplicate resume attempts on a later poll, but that is preferable to
silently losing suspended work.

Provider-wide ingest failures should raise `BatchIngestException` from `poll`.
The bridge catches that specific exception and resumes every origin with an
out-of-band exception payload.

## Platform Assumptions

The code assumes it is running inside LangGraph platform execution where
`get_config()[CONF]` includes assistant, thread, task, and cron metadata. Direct
local calls to `wait` outside a LangGraph run are not a supported mode.

`USE_CRONS` is derived at import time from `LANGSMITH_LANGGRAPH_API_VARIANT`.
Tests or callers that need local scheduling behavior must set the environment
before importing `_base`.

