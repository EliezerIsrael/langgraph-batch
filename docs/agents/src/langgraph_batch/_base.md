# `src/langgraph_batch/_base.py`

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

1. Reads LangGraph runtime config for the current graph, thread, and task.
2. Calls `interrupt(task)` with the item and origin metadata.
3. On `GraphInterrupt`, enqueues a run on the bridge graph.
4. Re-raises the interrupt so the caller remains suspended.

The bridge graph receives events:

- `submit`: add a task to the queue and maybe create a provider batch.
- `poll`: poll in-flight provider batches and maybe resume original callers.

## Scheduler Boundary

The core talks to `langgraph_batch._scheduler.get_scheduler()` instead of the
LangGraph Platform SDK. The default scheduler is `LocalGraphScheduler`, which
runs registered compiled graphs in-process.

Local callers must register their compiled caller graph with `register_graph`.
Bridge graphs register themselves during construction.

`wait(..., thread_id=None)` derives a bridge thread id from the bridge graph id
and caller thread id. Passing an explicit `thread_id` opts into a shared bridge
queue across caller threads.

## State Reducers

`tasks` and `in_flight` are reducer-backed state fields. Their reducers accept
both single values and lists because LangGraph updates can arrive in either
shape. `CLEAR_STATE` clears queued tasks and transient poll state after
successful submission/completion.

`RemoveBatch` exists because removing one in-flight batch must be expressed as a
reducer update, not by replacing state wholesale.

## Submit Timing

The built-in `BatchPolicy` is the preferred path for normal batching. It
supports:

- `max_batch_size`: hard cap on one provider batch.
- `idle_flush_seconds`: submit an underfilled queue after no new arrivals.
- `max_wait_seconds`: submit once the oldest queued task has waited too long.

Flushes are bridge events scheduled through the active scheduler. Durable
schedulers must persist them just like poll events.

The default `should_submit` is `_submit_after_minute`. It submits immediately
when `last_submit_time is None`; this avoids stranding the first task forever.
After that, it waits at least 60 seconds between submissions to reduce provider
rate-limit pressure.

Custom `should_submit` callbacks may be sync or async. They receive queued
`QueueItem` objects, not raw task payloads, so they can inspect origin metadata
if needed. They cannot be combined with built-in policy arguments.

The queue reducer deduplicates by origin task id. This is required because when
one provider batch resumes only some parallel interrupts, LangGraph can re-fire
still-pending interrupts; those re-fires must not enqueue duplicate provider
requests.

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

## Runtime Assumptions

The code assumes it is running inside a LangGraph execution where
`get_config()[CONF]` includes thread and task metadata. Direct calls to `wait`
outside a LangGraph run are not a supported mode.

Local caller graph configs must include `configurable["graph_id"]` unless the
runtime provides `assistant_id`.
