import datetime

import pytest

from langgraph_batch._base import (
    CLEAR_STATE,
    _batch_exception,
    _map_results_to_origins,
    _maybe_await,
    _reduce_batch,
    _reduce_in_flight,
    _submit_after_minute,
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
