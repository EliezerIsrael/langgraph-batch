from __future__ import annotations

import asyncio
import operator
import time
from typing import Annotated, Any

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import StateGraph
from typing_extensions import TypedDict

from langgraph_batch import Bridge, LocalGraphScheduler, register_graph, set_scheduler


class State(TypedDict):
    topic: str
    drafts: Annotated[list[str], operator.add]


class DelayedDraftProvider:
    def __init__(self, *, ready_after_seconds: float = 0.05) -> None:
        self.ready_after_seconds = ready_after_seconds
        self.batches: dict[str, dict[str, Any]] = {}

    async def submit(self, tasks: list[dict[str, str]]) -> str:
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
            str(index): f"{task['kind']} draft about {task['topic']}"
            for index, task in enumerate(batch["tasks"])
        }


async def main() -> None:
    scheduler = LocalGraphScheduler()
    set_scheduler(scheduler)

    provider = DelayedDraftProvider()
    bridge = Bridge(
        provider.submit,
        provider.poll,
        graph_id="draft-bridge",
        poll_interval_seconds=0.01,
        should_submit=lambda tasks, _last_submit: len(tasks) >= 2,
    )

    async def title(state: State) -> dict[str, list[str]]:
        result = await bridge.wait(
            {"kind": "title", "topic": state["topic"]},
            thread_id="shared-draft-queue",
        )
        return {"drafts": [result]}

    async def summary(state: State) -> dict[str, list[str]]:
        result = await bridge.wait(
            {"kind": "summary", "topic": state["topic"]},
            thread_id="shared-draft-queue",
        )
        return {"drafts": [result]}

    graph = (
        StateGraph(State)
        .add_node(title)
        .add_node(summary)
        .add_edge("__start__", "title")
        .add_edge("__start__", "summary")
        .add_edge("title", "__end__")
        .add_edge("summary", "__end__")
        .compile(checkpointer=InMemorySaver())
    )
    register_graph("draft-graph", graph)

    config = {"configurable": {"thread_id": "run-1", "graph_id": "draft-graph"}}
    await graph.ainvoke({"topic": "batch APIs", "drafts": []}, config)
    await scheduler.drain()

    state = await graph.aget_state(config)
    print(state.values["drafts"])
    print(f"provider batches submitted: {len(provider.batches)}")


if __name__ == "__main__":
    asyncio.run(main())
