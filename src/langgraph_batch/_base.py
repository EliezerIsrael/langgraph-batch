import asyncio
import collections.abc
import datetime
import types
import typing
import uuid
from collections import defaultdict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.config import get_config
from langgraph.constants import CONF
from langgraph.errors import GraphInterrupt
from langgraph.graph import StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command, Send, interrupt
from typing_extensions import Annotated, TypedDict

from langgraph_batch._scheduler import get_scheduler, register_graph
from langgraph_batch.errors import BatchIngestException
from langgraph_batch.types import InFlightBatch, QueueItem, RemoveBatch, T, U, V

if typing.TYPE_CHECKING:
    pass

BatchDecision = bool | typing.Awaitable[bool]
CLEAR_STATE = {"__langgraph_batch_op__": "clear"}
CONFIG_KEY_TASK_ID = "__pregel_task_id"


class CompiledBridge(CompiledStateGraph, typing.Generic[T, U]):
    def __init__(
        self,
        *args: typing.Any,
        graph_id: str = "LangGraphBatch",
        __output_coercer__: typing.Callable[[U], typing.Any] | None = None,
        **kwargs: typing.Any,
    ) -> None:
        graph_id_ = kwargs.pop("__graph_id__", graph_id)
        super().__init__(*args, **kwargs)
        if graph_id_ is not None:
            self.__graph_id__ = graph_id_
        else:
            self.__graph_id__ = graph_id
        self.__output_coercer__ = __output_coercer__

    async def wait(self, item: T, *, thread_id: str | None = None) -> U:
        result = await wait(item, bridge_id=self.__graph_id__, thread_id=thread_id)
        if self.__output_coercer__ is not None:
            result = self.__output_coercer__(result)
        return result


async def _compiled_wait(
    self: typing.Any, item: T, *, thread_id: str | None = None
) -> U:
    result = await wait(item, bridge_id=self.__graph_id__, thread_id=thread_id)
    if self.__output_coercer__ is not None:
        result = self.__output_coercer__(result)
    return result


class Bridge:
    """A bridge for batch processing."""

    def __new__(
        self,
        submit: typing.Callable[[list[T]], typing.Awaitable[U]],
        poll: typing.Callable[[U], typing.Awaitable[V]],
        *,
        should_submit: typing.Optional[
            typing.Callable[
                [list[QueueItem[T]], typing.Optional[datetime.datetime]], BatchDecision
            ]
        ] = None,
        graph_id: str = "LangGraphBatch",
        __output_coercer__: typing.Callable[[U], V] | None = None,
        poll_interval_seconds: float = 30,
        checkpointer: typing.Any = None,
        # job_ttl: typing.Optional[datetime.timedelta] = MISSING, # type: ignore
    ) -> CompiledBridge:
        if not asyncio.iscoroutinefunction(submit):
            raise ValueError("submit must be a coroutine function")
        if not asyncio.iscoroutinefunction(poll):
            raise ValueError("poll must be a coroutine function")
        if should_submit is None:
            should_submit = _submit_after_minute

        class InputSchema(TypedDict):
            tasks: typing.Annotated[list[QueueItem[T]], _reduce_batch]
            event: typing.Optional[typing.Literal["poll", "submit"]]
            in_flight: Annotated[list[InFlightBatch[T]], _reduce_in_flight]

        class State(InputSchema):
            last_submit_time: typing.Optional[datetime.datetime]

        async def route_entry(
            state: State,
        ) -> typing.Union[
            typing.Literal["check_should_submit"],
            typing.Sequence[typing.Union[Send, typing.Literal["check_should_submit"]]],
        ]:
            # The bridge stuff can be triggered when:
            # 1. A new task is enqueued
            # 2. A auto-cron to poll tasks is triggered
            if state.get("event") == "submit":
                return "check_should_submit"
            elif state.get("event") == "poll":
                result = [
                    *[
                        Send("poll_batch", batch_val)
                        for batch_val in state.get("in_flight", [])
                    ],
                    "check_should_submit",
                ]
                return result
            else:
                raise ValueError("Invalid event")

        async def create_batch(state: State) -> dict:
            tasks = state.get("tasks", [])
            task_values = [task["task"] for task in tasks]
            batch_payload = await submit(task_values)
            # Start the poller
            batch_id = str(uuid.uuid4())
            configurable = get_config()[CONF]
            bridge_thread_id = configurable["thread_id"]
            in_flight = InFlightBatch(
                batch_id=batch_id,
                batch_payload=batch_payload,
                origins=[task["origin"] for task in tasks],
            )
            await _schedule_poll(
                graph_id=graph_id,
                thread_id=bridge_thread_id,
                after_seconds=poll_interval_seconds,
            )
            return {
                "last_submit_time": datetime.datetime.now(datetime.timezone.utc),
                "tasks": CLEAR_STATE,
                "in_flight": in_flight,
            }

        async def check_should_submit(state: State):
            last_submit_time = state.get("last_submit_time")
            if state.get("tasks"):
                resp = await _maybe_await(
                    should_submit(state["tasks"], last_submit_time)
                )
                goto = "create_batch" if resp else "__end__"
            else:
                goto = "__end__"
            update = (
                {"last_submit_time": last_submit_time}
                if last_submit_time is not None
                else {}
            )
            return Command(update=update, goto=goto)

        async def poll_batch(state: InFlightBatch) -> dict:
            try:
                poll_result = await poll(state["batch_payload"])
            except BatchIngestException as e:
                poll_result = e

            if poll_result is not None:
                # Now we need to re-trigger ALL the original tasks
                to_resume = defaultdict(dict)
                task_results = _map_results_to_origins(state["origins"], poll_result)
                for origin, result in task_results:
                    to_resume[(origin["assistant_id"], origin["thread_id"])][
                        origin["task_id"]
                    ] = result
                await asyncio.gather(
                    *[
                        get_scheduler().resume(
                            thread_id=thread_id,
                            graph_id=assistant_id,
                            task_resumes=task_resumes,
                        )
                        for (assistant_id, thread_id), task_resumes in to_resume.items()
                    ]
                )
                return {
                    "in_flight": _remove_batch(state["batch_id"]),
                }
            configurable = get_config()[CONF]
            await _schedule_poll(
                graph_id=graph_id,
                thread_id=configurable["thread_id"],
                after_seconds=poll_interval_seconds,
            )

        if checkpointer is None:
            checkpointer = InMemorySaver()
        compiled = (
            StateGraph(State, input_schema=InputSchema)
            .add_node(poll_batch)
            .add_node(create_batch)
            .add_node(check_should_submit)
            .add_conditional_edges(
                "__start__", route_entry, ["poll_batch", "check_should_submit"]
            )
            .compile(checkpointer=checkpointer, name=graph_id)
        )
        compiled.__graph_id__ = graph_id
        compiled.__output_coercer__ = __output_coercer__
        compiled.wait = types.MethodType(_compiled_wait, compiled)

        register_graph(graph_id, compiled)

        return typing.cast(CompiledBridge[typing.Any, typing.Any], compiled)

    def __init__(
        self,
        submit: typing.Callable[[list[T]], typing.Awaitable[U]],
        poll: typing.Callable[[U], typing.Awaitable[V]],
        *,
        should_submit: typing.Optional[
            typing.Callable[
                [list[QueueItem[T]], typing.Optional[datetime.datetime]], BatchDecision
            ]
        ] = None,
        graph_id: str = "LangGraphBatch",
        poll_interval_seconds: float = 30,
        checkpointer: typing.Any = None,
        # job_ttl: typing.Optional[datetime.timedelta] = MISSING, # type: ignore
    ) -> None:
        """Bridge construction is handled by __new__."""
        ...


async def wait(
    item: T,
    *,
    bridge_id: str,  # Graph ID (~ assistant_id) of the graph in your deployment.
    thread_id: str | None = None,
) -> None:
    configurable = get_config()[CONF]
    task_id = configurable[CONFIG_KEY_TASK_ID]
    assistant_id = _current_graph_id(configurable)
    origin_thread_id = configurable["thread_id"]
    bridge_thread_id = thread_id or f"{bridge_id}:{origin_thread_id}"
    task = {
        "task": item,
        "origin": {
            "assistant_id": assistant_id,
            "thread_id": origin_thread_id,
            "task_id": task_id,
        },
    }
    try:
        result = interrupt(task)
        if isinstance(result, dict) and (
            out_of_band := result.get("__langgraph_batch__")
        ):
            if out_of_band["kind"] == "exception":
                raise BatchIngestException(out_of_band["detail"])
            raise NotImplementedError(f"Unknown out of band type: {out_of_band}")
        return result
    except GraphInterrupt as exc:
        task["origin"]["task_id"] = _resume_id_from_interrupt(exc, task_id)
        await get_scheduler().submit(
            thread_id=bridge_thread_id,
            graph_id=bridge_id,
            input={
                "event": "submit",
                "tasks": task,
            },
        )
        raise


async def _schedule_poll(
    *,
    graph_id: str,
    thread_id: str,
    after_seconds: float,
) -> None:
    await get_scheduler().schedule_poll(
        graph_id=graph_id,
        thread_id=thread_id,
        after_seconds=after_seconds,
        input={
            "event": "poll",
        },
    )


def _current_graph_id(configurable: dict[str, typing.Any]) -> str:
    if graph_id := configurable.get("assistant_id") or configurable.get("graph_id"):
        return graph_id
    raise ValueError(
        "LangGraph Batch local execution requires configurable['graph_id'] for caller graphs"
    )


def _resume_id_from_interrupt(exc: GraphInterrupt, fallback: str) -> str:
    if exc.args and exc.args[0]:
        interrupt = exc.args[0][0]
        if interrupt_id := getattr(interrupt, "id", None):
            return interrupt_id
    return fallback


async def _maybe_await(value: BatchDecision) -> bool:
    if isinstance(value, collections.abc.Awaitable):
        return await value
    return value


def _batch_exception(detail: str) -> dict[str, dict[str, str]]:
    return {
        "__langgraph_batch__": {
            "kind": "exception",
            "detail": detail,
        }
    }


def _exception_detail(error: Exception) -> str:
    if isinstance(error, BatchIngestException):
        return error.detail
    return str(error)


def _map_results_to_origins(
    origins: typing.Sequence[dict[str, str]], poll_result: typing.Any
) -> list[tuple[dict[str, str], typing.Any]]:
    if isinstance(poll_result, Exception):
        response = _batch_exception(_exception_detail(poll_result))
        return [(origin, response) for origin in origins]

    if isinstance(poll_result, collections.abc.Mapping):
        mapped = []
        for index, origin in enumerate(origins):
            if str(index) in poll_result:
                result = poll_result[str(index)]
            elif origin["task_id"] in poll_result:
                result = poll_result[origin["task_id"]]
            else:
                result = _batch_exception(
                    f"Batch result missing output for task {origin['task_id']}"
                )
            mapped.append((origin, result))
        return mapped

    if isinstance(poll_result, collections.abc.Sequence) and not isinstance(
        poll_result, str | bytes
    ):
        mapped = []
        for index, origin in enumerate(origins):
            if index < len(poll_result):
                result = poll_result[index]
            else:
                result = _batch_exception(
                    f"Batch result missing output for task {origin['task_id']}"
                )
            mapped.append((origin, result))
        return mapped

    response = _batch_exception(
        f"Batch poll returned unsupported result type {type(poll_result).__name__}"
    )
    return [(origin, response) for origin in origins]


def _reduce_batch(existing: list[T] | None, new: T | list[T] | dict) -> list[T]:
    if _is_clear_state(new):
        return []
    existing = existing if existing is not None else []
    if isinstance(new, list):
        if any(_is_clear_state(item) for item in new):
            return []
        return [*existing, *new]
    return [*existing, new]


def _reduce_in_flight(
    existing: list[InFlightBatch[T]] | None,
    new: InFlightBatch[T] | list[InFlightBatch[T]] | RemoveBatch | dict,
) -> list[InFlightBatch[T]]:
    if _is_clear_state(new):
        return []
    existing = existing if existing is not None else []
    if _is_remove_batch(new):
        return [batch for batch in existing if batch["batch_id"] != new["batch_id"]]
    if isinstance(new, RemoveBatch):
        return [batch for batch in existing if batch["batch_id"] != new.batch_id]
    if isinstance(new, list) and any(_is_clear_state(item) for item in new):
        return []
    if isinstance(new, dict) and "batch_id" in new:
        new = [new]
    return [*existing, *new]


def _is_clear_state(value: typing.Any) -> bool:
    return isinstance(value, dict) and value.get("__langgraph_batch_op__") == "clear"


def _remove_batch(batch_id: str) -> dict[str, str]:
    return {"__langgraph_batch_op__": "remove_batch", "batch_id": batch_id}


def _is_remove_batch(value: typing.Any) -> bool:
    return (
        isinstance(value, dict)
        and value.get("__langgraph_batch_op__") == "remove_batch"
        and "batch_id" in value
    )


async def _submit_after_minute(
    tasks: list, last_submit: typing.Optional[datetime.datetime]
) -> bool:
    if not tasks:
        return False
    if last_submit is None:
        return True
    # Main goal here is to avoid getting rate limited
    return (
        datetime.datetime.now(datetime.timezone.utc) - last_submit
    ).total_seconds() > 60
