# `src/batch_bridge`

This package is split into a provider-neutral LangGraph bridge core and thin
provider adapters.

## Ownership Boundaries

- `_base.py`: LangGraph interrupt, queueing, polling, and resume mechanics.
- `_scheduler.py`: local graph scheduling and the replaceable runtime boundary.
- `_postgres.py`: durable PostgreSQL scheduler and poll job claiming.
- `_openai.py`: OpenAI Chat Completions Batch API shape.
- `_anthropic.py`: Anthropic Message Batches shape.
- `types.py`: internal coordination payloads shared across the core.
- `errors.py`: exception type used for provider-wide ingest failures.
- `__init__.py`: lazy public API wrappers.

Provider adapters should not know how LangGraph resumption works. They should
only submit batches and poll into BatchBridge's result shapes.

The core should not know provider status names beyond `None` meaning "not
ready" and mappings/sequences/exceptions meaning "ready enough to resume." It
also should not import LangGraph Platform SDKs directly; use the scheduler
boundary.
