from __future__ import annotations

import asyncio
import typing
from collections import defaultdict

from langgraph.types import Command


class LangGraphBatchScheduler(typing.Protocol):
    """Runtime boundary used by LangGraph Batch graphs."""

    async def submit(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
    ) -> None: ...

    async def schedule_poll(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
        after_seconds: float,
    ) -> None: ...

    async def resume(
        self,
        *,
        graph_id: str,
        thread_id: str,
        task_resumes: dict[str, typing.Any],
    ) -> None: ...


class DurableLangGraphBatchScheduler(LangGraphBatchScheduler, typing.Protocol):
    """Scheduler contract for restart-safe batch polling."""

    async def setup(self) -> None: ...

    async def run_due_jobs(self, *, limit: int = 100) -> int: ...

    async def run_until_idle(self, *, limit: int = 100) -> int: ...


class LocalGraphScheduler:
    """In-process scheduler for local LangGraph execution."""

    def __init__(self) -> None:
        self._graphs: dict[str, typing.Any] = {}
        self._background_tasks: set[asyncio.Task[typing.Any]] = set()
        self._locks: defaultdict[tuple[str, str], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )
        self._pending_submits: defaultdict[
            tuple[str, str], list[dict[str, typing.Any]]
        ] = defaultdict(list)
        self._pending_submit_tasks: set[tuple[str, str]] = set()

    def register_graph(self, graph_id: str, graph: typing.Any) -> None:
        self._graphs[graph_id] = graph

    async def submit(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
    ) -> None:
        graph = self._get_graph(graph_id)
        lock = self._locks[(graph_id, thread_id)]
        if lock.locked():
            if _is_submit_input(input):
                key = (graph_id, thread_id)
                self._pending_submits[key].append(input)
                if key not in self._pending_submit_tasks:
                    self._pending_submit_tasks.add(key)
                    self._track_background_task(
                        self._invoke_pending_submits_when_available(graph_id, thread_id)
                    )
            else:
                self._track_background_task(
                    self._invoke_when_available(graph_id, thread_id, input)
                )
            return
        async with lock:
            await graph.ainvoke(input, _config(thread_id, graph_id))

    async def schedule_poll(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
        after_seconds: float,
    ) -> None:
        self._track_background_task(
            self._delayed_poll(graph_id, thread_id, input, after_seconds)
        )

    async def resume(
        self,
        *,
        graph_id: str,
        thread_id: str,
        task_resumes: dict[str, typing.Any],
    ) -> None:
        graph = self._get_graph(graph_id)
        config = _config(thread_id, graph_id)
        async with self._locks[(graph_id, thread_id)]:
            await graph.ainvoke(
                Command(resume=_coerce_resume(task_resumes)),
                config,
            )
            while True:
                state = await graph.aget_state(config)
                if not state.next:
                    return
                checkpoint_id = state.config["configurable"].get("checkpoint_id")
                await graph.ainvoke(None, config)
                next_state = await graph.aget_state(config)
                next_checkpoint_id = next_state.config["configurable"].get(
                    "checkpoint_id"
                )
                if next_checkpoint_id == checkpoint_id or _has_interrupts_on_next(
                    next_state
                ):
                    return

    async def drain(self) -> None:
        idle_rounds = 0
        while True:
            if self._background_tasks:
                idle_rounds = 0
                await asyncio.gather(*self._background_tasks)
            else:
                idle_rounds += 1
            if idle_rounds >= 3:
                return
            await asyncio.sleep(0)

    async def _delayed_poll(
        self,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
        after_seconds: float,
    ) -> None:
        if after_seconds > 0:
            await asyncio.sleep(after_seconds)
        await self._invoke_when_available(graph_id, thread_id, input)

    async def _invoke_when_available(
        self,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
    ) -> None:
        graph = self._get_graph(graph_id)
        async with self._locks[(graph_id, thread_id)]:
            await graph.ainvoke(input, _config(thread_id, graph_id))

    async def _invoke_pending_submits_when_available(
        self,
        graph_id: str,
        thread_id: str,
    ) -> None:
        key = (graph_id, thread_id)
        graph = self._get_graph(graph_id)
        try:
            while self._pending_submits[key]:
                async with self._locks[key]:
                    inputs = self._pending_submits.pop(key, [])
                    if inputs:
                        await graph.ainvoke(
                            _merge_submit_inputs(inputs),
                            _config(thread_id, graph_id),
                        )
        finally:
            self._pending_submit_tasks.discard(key)
            if self._pending_submits[key]:
                self._pending_submit_tasks.add(key)
                self._track_background_task(
                    self._invoke_pending_submits_when_available(graph_id, thread_id)
                )

    def _track_background_task(
        self, coroutine: typing.Coroutine[typing.Any, typing.Any, typing.Any]
    ) -> None:
        task = asyncio.create_task(coroutine)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def _get_graph(self, graph_id: str) -> typing.Any:
        try:
            return self._graphs[graph_id]
        except KeyError as exc:
            raise ValueError(f"Graph {graph_id!r} is not registered") from exc


_scheduler: LangGraphBatchScheduler = LocalGraphScheduler()


def get_scheduler() -> LangGraphBatchScheduler:
    return _scheduler


def set_scheduler(scheduler: LangGraphBatchScheduler) -> None:
    global _scheduler
    _scheduler = scheduler


def register_graph(graph_id: str, graph: typing.Any) -> None:
    scheduler = get_scheduler()
    if not hasattr(scheduler, "register_graph"):
        raise TypeError("Current scheduler does not support graph registration")
    scheduler.register_graph(graph_id, graph)


def _config(thread_id: str, graph_id: str) -> dict[str, dict[str, str]]:
    return {"configurable": {"thread_id": thread_id, "graph_id": graph_id}}


def _coerce_resume(task_resumes: dict[str, typing.Any]) -> typing.Any:
    return task_resumes


def _has_interrupts_on_next(state: typing.Any) -> bool:
    next_nodes = set(state.next)
    return any(
        task.name in next_nodes and getattr(task, "interrupts", None)
        for task in state.tasks
    )


def _is_submit_input(input: dict[str, typing.Any]) -> bool:
    return input.get("event") == "submit" and "tasks" in input


def _merge_submit_inputs(
    inputs: typing.Sequence[dict[str, typing.Any]],
) -> dict[str, typing.Any]:
    tasks = []
    for input in inputs:
        input_tasks = input["tasks"]
        if isinstance(input_tasks, list):
            tasks.extend(input_tasks)
        else:
            tasks.append(input_tasks)
    return {"event": "submit", "tasks": tasks}
