# `src/langgraph_batch/types.py`

These types describe LangGraph Batch's internal coordination payloads. They are
small, but they are part of the runtime contract between the suspended caller
graph and the bridge graph.

## Origin

`Origin` identifies the exact interrupted caller task:

- `assistant_id`: the caller assistant to resume.
- `thread_id`: the caller thread to resume.
- `task_id`: the interrupted LangGraph task id.

Do not replace this with provider-specific ids. Provider ids belong in batch
payloads; origin ids belong to LangGraph resumption.

## QueueItem

`QueueItem` wraps a raw task with its `Origin`. Custom `should_submit` callbacks
receive queue items, not raw tasks.

## InFlightBatch

`InFlightBatch` stores the provider `batch_payload` plus the list of origins
that must be resumed when that provider batch completes.

The `batch_id` here is LangGraph Batch's own UUID for reducer removal. It is not
necessarily the provider batch id. The provider id usually lives inside
`batch_payload`.

## RemoveBatch

`RemoveBatch` is a reducer command object. It should only be used as an
`in_flight` state update.

