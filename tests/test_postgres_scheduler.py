from __future__ import annotations

import asyncio
import operator
import os
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import StateGraph
from typing_extensions import TypedDict

from langgraph_batch import Bridge, PostgresScheduler, register_graph, set_scheduler

POSTGRES_DSN = os.getenv(
    "BATCH_BRIDGE_POSTGRES_DSN", "postgresql://localhost:5432/postgres"
)


class State(TypedDict):
    prompt: str
    result: str | None


class CallState(TypedDict):
    seed: int
    results: Annotated[list[str], operator.add]


class RecordingProvider:
    def __init__(self, *, ready_after_polls: int = 1) -> None:
        self.batches: dict[str, dict[str, Any]] = {}
        self.ready_after_polls = ready_after_polls

    async def submit(self, tasks: list[dict[str, str]]) -> str:
        batch_id = f"batch-{len(self.batches)}"
        self.batches[batch_id] = {
            "tasks": tasks,
            "started_at": time.monotonic(),
            "polls": 0,
        }
        return batch_id

    async def poll(self, batch_id: str) -> dict[str, str] | None:
        batch = self.batches[batch_id]
        batch["polls"] += 1
        if batch["polls"] < self.ready_after_polls:
            return None
        return {
            str(index): f"processed {task.get('prompt', task.get('label'))}"
            for index, task in enumerate(batch["tasks"])
        }


@pytest.fixture
async def postgres_table() -> str:
    pytest.importorskip("psycopg")
    table_name = f"langgraph_batch_test_{uuid.uuid4().hex}"
    scheduler = PostgresScheduler(POSTGRES_DSN, table_name=table_name)
    try:
        await scheduler.setup()
    except Exception as exc:
        pytest.skip(f"PostgreSQL is not available at {POSTGRES_DSN}: {exc!r}")
    try:
        yield table_name
    finally:
        async with await scheduler._connect(autocommit=True) as conn:
            await conn.execute(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.anyio
async def test_postgres_scheduler_setup_is_idempotent(postgres_table: str) -> None:
    scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)

    await scheduler.setup()
    await scheduler.setup()


def test_postgres_scheduler_rejects_invalid_table_names() -> None:
    with pytest.raises(ValueError, match="Invalid PostgreSQL identifier"):
        PostgresScheduler(POSTGRES_DSN, table_name="bad;drop")


@pytest.mark.anyio
async def test_postgres_scheduler_ignores_future_jobs(postgres_table: str) -> None:
    scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)
    await scheduler.schedule_poll(
        graph_id="bridge",
        thread_id="thread",
        input={"event": "poll"},
        after_seconds=3600,
    )

    assert await scheduler.run_due_jobs() == 0
    assert [job["status"] for job in await _fetch_jobs(scheduler)] == ["pending"]


@pytest.mark.anyio
async def test_postgres_scheduler_retries_failed_jobs(postgres_table: str) -> None:
    scheduler = PostgresScheduler(
        POSTGRES_DSN,
        table_name=postgres_table,
        retry_backoff_seconds=0.01,
    )
    await scheduler.schedule_poll(
        graph_id="missing-graph",
        thread_id="thread",
        input={"event": "poll"},
        after_seconds=0,
    )

    assert await scheduler.run_due_jobs() == 1

    jobs = await _fetch_jobs(scheduler)
    assert len(jobs) == 1
    assert jobs[0]["status"] == "pending"
    assert jobs[0]["attempts"] == 1
    assert "not registered" in jobs[0]["last_error"]


@pytest.mark.anyio
async def test_postgres_scheduler_does_not_reclaim_live_running_jobs(
    postgres_table: str,
) -> None:
    first_scheduler = PostgresScheduler(
        POSTGRES_DSN,
        table_name=postgres_table,
        job_lock_timeout_seconds=60,
    )
    await first_scheduler.schedule_poll(
        graph_id="bridge",
        thread_id="thread",
        input={"event": "poll"},
        after_seconds=0,
    )

    assert len(await first_scheduler._claim_due_jobs(limit=1)) == 1

    second_scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)
    assert await second_scheduler._claim_due_jobs(limit=1) == []


@pytest.mark.anyio
async def test_postgres_scheduler_resumes_from_persisted_poll_job(
    postgres_table: str,
) -> None:
    provider = RecordingProvider()
    first_scheduler = PostgresScheduler(
        POSTGRES_DSN,
        table_name=postgres_table,
        retry_backoff_seconds=0.01,
    )
    set_scheduler(first_scheduler)

    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="pg-bridge",
        poll_interval_seconds=0,
        should_submit=lambda _tasks, _last_submit: True,
    )

    async def model(state: State) -> dict[str, str]:
        result = await bridge.wait({"prompt": state["prompt"]})
        return {"result": result}

    graph = (
        StateGraph(State)
        .add_node(model)
        .add_edge("__start__", "model")
        .add_edge("model", "__end__")
        .compile(checkpointer=InMemorySaver())
    )
    register_graph("pg-caller", graph)

    config = {"configurable": {"thread_id": "caller-1", "graph_id": "pg-caller"}}
    await graph.ainvoke({"prompt": "hello", "result": None}, config)
    state = await graph.aget_state(config)

    assert state.next == ("model",)
    assert len(provider.batches) == 1

    restarted_scheduler = PostgresScheduler(
        POSTGRES_DSN,
        table_name=postgres_table,
        retry_backoff_seconds=0.01,
    )
    set_scheduler(restarted_scheduler)
    register_graph("pg-bridge", bridge)
    register_graph("pg-caller", graph)

    assert await restarted_scheduler.run_until_idle() == 1

    state = await graph.aget_state(config)
    assert state.next == ()
    assert state.values["result"] == "processed hello"


@pytest.mark.anyio
async def test_postgres_scheduler_polls_until_provider_is_ready(
    postgres_table: str,
) -> None:
    provider = RecordingProvider(ready_after_polls=2)
    scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)
    set_scheduler(scheduler)
    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="pg-not-ready-bridge",
        poll_interval_seconds=0,
        should_submit=lambda _tasks, _last_submit: True,
    )

    async def model(state: State) -> dict[str, str]:
        result = await bridge.wait({"prompt": state["prompt"]})
        return {"result": result}

    graph = (
        StateGraph(State)
        .add_node(model)
        .add_edge("__start__", "model")
        .add_edge("model", "__end__")
        .compile(checkpointer=InMemorySaver())
    )
    register_graph("pg-not-ready-caller", graph)

    config = {
        "configurable": {"thread_id": "not-ready", "graph_id": "pg-not-ready-caller"}
    }
    await graph.ainvoke({"prompt": "later", "result": None}, config)

    assert await scheduler.run_due_jobs() == 1
    state = await graph.aget_state(config)
    assert state.next == ("model",)
    assert len(await _fetch_jobs(scheduler)) == 1

    assert await scheduler.run_due_jobs() == 1
    state = await graph.aget_state(config)
    assert state.next == ()
    assert state.values["result"] == "processed later"
    assert await _fetch_jobs(scheduler) == []


@pytest.mark.anyio
async def test_postgres_scheduler_handles_parallel_batching(
    postgres_table: str,
) -> None:
    provider = RecordingProvider()
    scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)
    set_scheduler(scheduler)
    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="pg-parallel-bridge",
        poll_interval_seconds=0,
        should_submit=lambda tasks, _last_submit: len(tasks) >= 2,
    )

    async def left(state: CallState) -> dict[str, list[str]]:
        result = await bridge.wait({"label": "left", "seed": state["seed"]})
        return {"results": [result]}

    async def right(state: CallState) -> dict[str, list[str]]:
        result = await bridge.wait({"label": "right", "seed": state["seed"]})
        return {"results": [result]}

    graph = (
        StateGraph(CallState)
        .add_node(left)
        .add_node(right)
        .add_edge("__start__", "left")
        .add_edge("__start__", "right")
        .add_edge("left", "__end__")
        .add_edge("right", "__end__")
        .compile(checkpointer=InMemorySaver())
    )
    register_graph("pg-parallel-caller", graph)

    config = {
        "configurable": {"thread_id": "parallel", "graph_id": "pg-parallel-caller"}
    }
    await graph.ainvoke({"seed": 7, "results": []}, config)
    assert await scheduler.run_until_idle() == 1

    state = await graph.aget_state(config)
    assert state.next == ()
    assert sorted(state.values["results"]) == ["processed left", "processed right"]
    assert len(provider.batches) == 1
    assert [task["label"] for task in provider.batches["batch-0"]["tasks"]] == [
        "left",
        "right",
    ]


@pytest.mark.anyio
async def test_postgres_scheduler_persists_idle_flush_jobs(
    postgres_table: str,
) -> None:
    provider = RecordingProvider()
    first_scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)
    set_scheduler(first_scheduler)
    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="pg-idle-flush-bridge",
        poll_interval_seconds=0,
        max_batch_size=2,
        idle_flush_seconds=0.01,
    )

    async def model(state: State) -> dict[str, str]:
        result = await bridge.wait({"prompt": state["prompt"]})
        return {"result": result}

    graph = (
        StateGraph(State)
        .add_node(model)
        .add_edge("__start__", "model")
        .add_edge("model", "__end__")
        .compile(checkpointer=InMemorySaver())
    )
    register_graph("pg-idle-flush-caller", graph)

    config = {
        "configurable": {
            "thread_id": "idle-flush",
            "graph_id": "pg-idle-flush-caller",
        }
    }
    await graph.ainvoke({"prompt": "partial", "result": None}, config)

    assert provider.batches == {}
    assert [job["input"] for job in await _fetch_jobs(first_scheduler)] == [
        {"event": "flush"}
    ]

    restarted_scheduler = PostgresScheduler(POSTGRES_DSN, table_name=postgres_table)
    set_scheduler(restarted_scheduler)
    register_graph("pg-idle-flush-bridge", bridge)
    register_graph("pg-idle-flush-caller", graph)

    await asyncio.sleep(0.02)
    assert await restarted_scheduler.run_until_idle() == 2

    state = await graph.aget_state(config)
    assert state.next == ()
    assert state.values["result"] == "processed partial"


@pytest.mark.anyio
async def test_postgres_scheduler_reclaims_expired_running_jobs(
    postgres_table: str,
) -> None:
    first_scheduler = PostgresScheduler(
        POSTGRES_DSN,
        table_name=postgres_table,
        job_lock_timeout_seconds=-1,
    )
    await first_scheduler.schedule_poll(
        graph_id="bridge",
        thread_id="thread",
        input={"event": "poll"},
        after_seconds=0,
    )

    claimed = await first_scheduler._claim_due_jobs(limit=1)
    assert len(claimed) == 1

    restarted_scheduler = PostgresScheduler(
        POSTGRES_DSN,
        table_name=postgres_table,
    )
    reclaimed = await restarted_scheduler._claim_due_jobs(limit=1)

    assert [job["id"] for job in reclaimed] == [claimed[0]["id"]]


@pytest.mark.anyio
async def test_postgres_scheduler_claims_each_due_job_once(
    postgres_table: str,
) -> None:
    schedulers = [
        PostgresScheduler(POSTGRES_DSN, table_name=postgres_table, worker_id=f"w-{i}")
        for i in range(2)
    ]
    for index in range(10):
        await schedulers[0].schedule_poll(
            graph_id="bridge",
            thread_id=f"thread-{index}",
            input={"event": "poll", "index": index},
            after_seconds=0,
        )

    claimed_by_worker = await asyncio.gather(
        schedulers[0]._claim_due_jobs(limit=5),
        schedulers[1]._claim_due_jobs(limit=5),
    )
    claimed_ids = [job["id"] for jobs in claimed_by_worker for job in jobs]

    assert len(claimed_ids) == 10
    assert len(set(claimed_ids)) == 10


@pytest.mark.anyio
async def test_postgres_scheduler_resumes_with_durable_checkpoints(
    postgres_table: str,
) -> None:
    provider = RecordingProvider()
    caller_id = f"durable-caller-{uuid.uuid4().hex}"
    bridge_id = f"durable-bridge-{uuid.uuid4().hex}"
    thread_id = f"durable-thread-{uuid.uuid4().hex}"
    bridge_thread_id = f"{bridge_id}:{thread_id}"

    async with (
        _postgres_saver() as first_bridge_saver,
        _postgres_saver() as first_caller_saver,
    ):
        first_scheduler = PostgresScheduler(
            POSTGRES_DSN,
            table_name=postgres_table,
            retry_backoff_seconds=0.01,
        )
        set_scheduler(first_scheduler)
        bridge = _build_bridge(provider, bridge_id, first_bridge_saver)
        graph = _build_caller_graph(bridge, first_caller_saver)
        register_graph(caller_id, graph)

        await graph.ainvoke(
            {"prompt": "durable", "result": None},
            {"configurable": {"thread_id": thread_id, "graph_id": caller_id}},
        )

        caller_state = await graph.aget_state(
            {"configurable": {"thread_id": thread_id, "graph_id": caller_id}}
        )
        bridge_state = await bridge.aget_state(
            {"configurable": {"thread_id": bridge_thread_id, "graph_id": bridge_id}}
        )
        assert caller_state.next == ("model",)
        assert bridge_state.values["in_flight"]

    async with (
        _postgres_saver() as second_bridge_saver,
        _postgres_saver() as second_caller_saver,
    ):
        restarted_scheduler = PostgresScheduler(
            POSTGRES_DSN,
            table_name=postgres_table,
            retry_backoff_seconds=0.01,
        )
        set_scheduler(restarted_scheduler)
        bridge = _build_bridge(provider, bridge_id, second_bridge_saver)
        graph = _build_caller_graph(bridge, second_caller_saver)
        register_graph(caller_id, graph)

        assert await restarted_scheduler.run_until_idle() == 1

        caller_state = await graph.aget_state(
            {"configurable": {"thread_id": thread_id, "graph_id": caller_id}}
        )
        bridge_state = await bridge.aget_state(
            {"configurable": {"thread_id": bridge_thread_id, "graph_id": bridge_id}}
        )
        assert caller_state.next == ()
        assert caller_state.values["result"] == "processed durable"
        assert bridge_state.values["in_flight"] == []


async def _fetch_jobs(scheduler: PostgresScheduler) -> list[dict[str, Any]]:
    dict_row = __import__("psycopg.rows", fromlist=["dict_row"]).dict_row
    async with await scheduler._connect(row_factory=dict_row) as conn:
        cursor = await conn.execute(
            f"""
            SELECT id, graph_id, thread_id, input, attempts, status, last_error
            FROM {scheduler.table_name}
            ORDER BY id
            """
        )
        return [dict(row) async for row in cursor]


@asynccontextmanager
async def _postgres_saver() -> AsyncIterator[AsyncPostgresSaver]:
    async with AsyncPostgresSaver.from_conn_string(POSTGRES_DSN) as saver:
        await saver.setup()
        yield saver


def _build_bridge(
    provider: RecordingProvider,
    graph_id: str,
    checkpointer: Any,
):
    return Bridge(
        provider.submit,
        provider.poll,
        graph_id=graph_id,
        poll_interval_seconds=0,
        should_submit=lambda _tasks, _last_submit: True,
        checkpointer=checkpointer,
    )


def _build_caller_graph(bridge: Any, checkpointer: Any):
    async def model(state: State) -> dict[str, str]:
        result = await bridge.wait({"prompt": state["prompt"]})
        return {"result": result}

    return (
        StateGraph(State)
        .add_node("model", model)
        .add_edge("__start__", "model")
        .add_edge("model", "__end__")
        .compile(checkpointer=checkpointer)
    )
