from __future__ import annotations

import operator
import time
from typing import Annotated, Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import StateGraph
from typing_extensions import TypedDict

from langgraph_batch import Bridge, LocalGraphScheduler, register_graph, set_scheduler


class CallState(TypedDict):
    seed: int
    results: Annotated[list[str], operator.add]


class ScenarioState(TypedDict):
    seed: int
    results: Annotated[list[str], operator.add]
    path: str


class DelayedMappingProvider:
    def __init__(self, *, ready_after_seconds: float) -> None:
        self.ready_after_seconds = ready_after_seconds
        self.batches: dict[str, dict[str, Any]] = {}

    async def submit(self, tasks: list[dict[str, Any]]) -> str:
        batch_id = f"batch-{len(self.batches)}"
        self.batches[batch_id] = {
            "tasks": tasks,
            "started_at": time.monotonic(),
        }
        return batch_id

    async def poll(self, batch_id: str) -> dict[str, str] | None:
        batch = self.batches[batch_id]
        if time.monotonic() - batch["started_at"] < self.ready_after_seconds:
            return None
        return {
            str(index): f"{task['label']}:{task['seed']}"
            for index, task in reversed(list(enumerate(batch["tasks"])))
        }

    def submitted_labels_by_seed(self) -> dict[int, list[str]]:
        labels: dict[int, list[str]] = {}
        for batch in self.batches.values():
            for task in batch["tasks"]:
                labels.setdefault(task["seed"], []).append(task["label"])
        return labels


@pytest.fixture
def local_scheduler() -> LocalGraphScheduler:
    scheduler = LocalGraphScheduler()
    set_scheduler(scheduler)
    return scheduler


@pytest.mark.anyio
async def test_local_langgraph_scenario_harness_handles_many_variable_runs(
    local_scheduler: LocalGraphScheduler,
) -> None:
    provider = DelayedMappingProvider(ready_after_seconds=0.001)
    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="scenario-bridge",
        poll_interval_seconds=0.005,
        should_submit=lambda _tasks, _last_submit: True,
    )

    async def start(state: ScenarioState) -> dict[str, list[str]]:
        return {"results": []}

    def route_after_start(state: ScenarioState) -> str:
        return "done" if state["seed"] % 11 == 0 else state["path"]

    async def alpha(state: ScenarioState) -> dict[str, list[str]]:
        first = await bridge.wait({"label": "alpha-1", "seed": state["seed"]})
        if state["seed"] % 2 == 0:
            second = await bridge.wait({"label": "alpha-2", "seed": state["seed"]})
            return {"results": [first, second]}
        return {"results": [first]}

    async def beta(state: ScenarioState) -> dict[str, list[str]]:
        results = []
        result = await bridge.wait({"label": "beta-left", "seed": state["seed"]})
        results.append(result)
        results.append(
            await bridge.wait({"label": "beta-right-1", "seed": state["seed"]})
        )
        if state["seed"] % 5 == 0:
            results.append(
                await bridge.wait({"label": "beta-right-2", "seed": state["seed"]})
            )
        return {"results": results}

    async def gamma(state: ScenarioState) -> dict[str, list[str]]:
        return {"results": []}

    graph = (
        StateGraph(ScenarioState)
        .add_node(start)
        .add_node(alpha)
        .add_node(beta)
        .add_node(gamma)
        .add_node("done", lambda _state: {})
        .add_edge("__start__", "start")
        .add_conditional_edges(
            "start",
            route_after_start,
            {
                "alpha": "alpha",
                "beta": "beta",
                "gamma": "gamma",
                "done": "done",
            },
        )
        .add_edge("alpha", "done")
        .add_edge("beta", "done")
        .add_edge("gamma", "done")
        .add_edge("done", "__end__")
        .compile(checkpointer=InMemorySaver())
    )
    register_graph("scenario-caller", graph)

    async def run_seed(seed: int) -> None:
        config = {
            "configurable": {
                "thread_id": f"scenario-{seed}",
                "graph_id": "scenario-caller",
            }
        }
        await graph.ainvoke(
            {"seed": seed, "results": [], "path": _scenario_path(seed)}, config
        )
        state = await graph.aget_state(config)
        if _expected_scenario_labels(seed):
            assert state.next != ()
        else:
            assert state.next == ()

    seeds = list(range(60))
    for seed in seeds:
        await run_seed(seed)
        await local_scheduler.drain()

    expected_by_seed = {
        seed: [f"{label}:{seed}" for label in _expected_scenario_labels(seed)]
        for seed in seeds
    }
    for seed in seeds:
        config = {
            "configurable": {
                "thread_id": f"scenario-{seed}",
                "graph_id": "scenario-caller",
            }
        }
        state = await graph.aget_state(config)
        assert state.next == (), seed
        assert state.tasks == (), seed
        assert state.values["results"] == expected_by_seed[seed], seed

    assert provider.submitted_labels_by_seed() == {
        seed: _expected_scenario_labels(seed)
        for seed in seeds
        if _expected_scenario_labels(seed)
    }
    assert sum(len(batch["tasks"]) for batch in provider.batches.values()) == sum(
        len(labels) for labels in expected_by_seed.values()
    )
    assert all(
        len({task["seed"] for task in batch["tasks"]}) == 1
        for batch in provider.batches.values()
    )
    assert all(batch["tasks"] for batch in provider.batches.values())


@pytest.mark.anyio
async def test_local_langgraph_batches_parallel_interrupts(
    local_scheduler: LocalGraphScheduler,
) -> None:
    provider = DelayedMappingProvider(ready_after_seconds=0.001)
    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="parallel-bridge",
        poll_interval_seconds=0.005,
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
    register_graph("parallel-caller", graph)

    config = {"configurable": {"thread_id": "parallel", "graph_id": "parallel-caller"}}
    await graph.ainvoke({"seed": 42, "results": []}, config)
    await local_scheduler.drain()
    state = await graph.aget_state(config)

    assert state.next == ()
    assert state.tasks == ()
    assert sorted(state.values["results"]) == ["left:42", "right:42"]
    assert len(provider.batches) == 1
    assert [task["label"] for task in provider.batches["batch-0"]["tasks"]] == [
        "left",
        "right",
    ]


def _scenario_path(seed: int) -> str:
    return ("alpha", "beta", "gamma")[seed % 3]


def _expected_scenario_labels(seed: int) -> list[str]:
    if seed % 11 == 0:
        return []
    labels = []
    path = _scenario_path(seed)
    if path == "alpha":
        labels.append("alpha-1")
        if seed % 2 == 0:
            labels.append("alpha-2")
    elif path == "beta":
        labels.extend(["beta-left", "beta-right-1"])
        if seed % 5 == 0:
            labels.append("beta-right-2")
    return labels
