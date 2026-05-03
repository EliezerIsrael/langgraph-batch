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

`QueueItem` wraps a raw task with its `Origin`.

- `queue_id`: unique id for removing selected queued tasks after a capped batch.
- `enqueued_at`: epoch timestamp used by idle and max-wait flush policies.
- `origin`: caller task identity.
- `task`: raw provider request payload.

Custom `should_submit` callbacks receive queue items, not raw tasks.

The bridge reducer deduplicates queue items by origin task id. Do not remove
that behavior without replacing it: partial batch resumes can cause LangGraph to
re-fire still-pending interrupts, and those re-fires should not duplicate
provider requests.

## InFlightBatch

`InFlightBatch` stores the provider `batch_payload` plus the list of origins
that must be resumed when that provider batch completes.

The `batch_id` here is LangGraph Batch's own UUID for reducer removal. It is not
necessarily the provider batch id. The provider id usually lives inside
`batch_payload`.

## RemoveBatch

`RemoveBatch` is a reducer command object. It should only be used as an
`in_flight` state update.

## RemoveTasks

`RemoveTasks` is the queued-task counterpart to `RemoveBatch`. It removes only
the queue ids selected for a provider batch, leaving overflow tasks queued for
the next batch.
