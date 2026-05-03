import datetime

import pytest

from langgraph_batch._base import (
    CLEAR_STATE,
    BatchPolicy,
    _batch_exception,
    _map_results_to_origins,
    _maybe_await,
    _next_flush_delay,
    _policy_should_submit,
    _reduce_batch,
    _reduce_in_flight,
    _remove_tasks,
    _submit_after_minute,
    _tasks_to_submit,
)
from langgraph_batch.errors import BatchIngestException
from langgraph_batch.types import RemoveBatch


def _origin(task_id: str) -> dict[str, str]:
    return {
        "assistant_id": "assistant",
        "thread_id": "thread",
        "task_id": task_id,
    }


def test_reduce_batch_appends_items_and_can_clear() -> None:
    assert _reduce_batch(None, {"task": "a"}) == [{"task": "a"}]
    assert _reduce_batch([{"task": "a"}], [{"task": "b"}]) == [
        {"task": "a"},
        {"task": "b"},
    ]
    assert _reduce_batch([{"task": "a"}], CLEAR_STATE) == []


def test_reduce_batch_can_remove_selected_tasks() -> None:
    tasks = [
        {"queue_id": "a", "task": "a"},
        {"queue_id": "b", "task": "b"},
        {"queue_id": "c", "task": "c"},
    ]

    assert _reduce_batch(tasks, _remove_tasks(["a", "c"])) == [
        {"queue_id": "b", "task": "b"}
    ]


def test_reduce_batch_deduplicates_refired_interrupts_by_origin() -> None:
    first = {
        "queue_id": "a",
        "task": "first",
        "origin": _origin("same-interrupt"),
    }
    duplicate = {
        "queue_id": "b",
        "task": "duplicate",
        "origin": _origin("same-interrupt"),
    }

    assert _reduce_batch([first], duplicate) == [first]


def test_reduce_in_flight_handles_remove_from_empty_state() -> None:
    assert _reduce_in_flight(None, RemoveBatch("missing")) == []


def test_reduce_in_flight_adds_and_removes_batches() -> None:
    batch = {"batch_id": "batch-1", "batch_payload": "payload", "origins": []}

    assert _reduce_in_flight(None, batch) == [batch]
    assert _reduce_in_flight([batch], RemoveBatch("batch-1")) == []


@pytest.mark.anyio
async def test_submit_after_minute_submits_first_batch_immediately() -> None:
    assert await _submit_after_minute([{"task": "a"}], None) is True


@pytest.mark.anyio
async def test_submit_after_minute_waits_after_recent_submit() -> None:
    now = datetime.datetime.now(datetime.timezone.utc)

    assert await _submit_after_minute([{"task": "a"}], now) is False


@pytest.mark.anyio
async def test_maybe_await_accepts_sync_and_async_decisions() -> None:
    async def async_decision() -> bool:
        return True

    assert await _maybe_await(False) is False
    assert await _maybe_await(async_decision()) is True


def test_batch_policy_submits_at_max_batch_size() -> None:
    policy = BatchPolicy(max_batch_size=2, idle_flush_seconds=60)
    tasks = [
        {"queue_id": "a", "enqueued_at": 1.0, "task": "a"},
        {"queue_id": "b", "enqueued_at": 2.0, "task": "b"},
    ]

    assert _policy_should_submit(tasks, policy) is True
    assert _tasks_to_submit(tasks, policy) == tasks


def test_batch_policy_caps_submitted_tasks() -> None:
    policy = BatchPolicy(max_batch_size=2)
    tasks = [
        {"queue_id": "a", "enqueued_at": 1.0, "task": "a"},
        {"queue_id": "b", "enqueued_at": 2.0, "task": "b"},
        {"queue_id": "c", "enqueued_at": 3.0, "task": "c"},
    ]

    assert _tasks_to_submit(tasks, policy) == tasks[:2]


def test_batch_policy_submits_idle_partial_batch() -> None:
    policy = BatchPolicy(max_batch_size=10, idle_flush_seconds=0)
    tasks = [{"queue_id": "a", "enqueued_at": 1.0, "task": "a"}]

    assert _policy_should_submit(tasks, policy) is True


def test_batch_policy_reports_next_flush_delay_for_underfilled_queue() -> None:
    policy = BatchPolicy(max_batch_size=10, idle_flush_seconds=60)
    tasks = [{"queue_id": "a", "enqueued_at": 1.0, "task": "a"}]

    assert _next_flush_delay(tasks, policy) is not None


def test_map_results_to_origins_uses_mapping_keys_not_output_order() -> None:
    origins = [_origin("task-a"), _origin("task-b")]
    poll_result = {
        "1": {"content": "second"},
        "0": {"content": "first"},
    }

    mapped = _map_results_to_origins(origins, poll_result)

    assert mapped == [
        (origins[0], {"content": "first"}),
        (origins[1], {"content": "second"}),
    ]


def test_map_results_to_origins_reports_missing_mapping_outputs() -> None:
    origin = _origin("task-a")

    mapped = _map_results_to_origins([origin], {})

    assert mapped == [
        (
            origin,
            _batch_exception("Batch result missing output for task task-a"),
        )
    ]


def test_map_results_to_origins_reports_batch_exceptions_to_all_origins() -> None:
    origins = [_origin("task-a"), _origin("task-b")]

    mapped = _map_results_to_origins(origins, BatchIngestException("failed"))

    assert mapped == [
        (origins[0], _batch_exception("failed")),
        (origins[1], _batch_exception("failed")),
    ]
