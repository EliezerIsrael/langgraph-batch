from __future__ import annotations

import json
import typing

from typing_extensions import TypedDict

from langgraph_batch._base import BatchDecision, Bridge, CompiledBridge

if typing.TYPE_CHECKING:
    from anthropic import AsyncAnthropic


class MessageInputs(TypedDict, total=False):
    model: typing.Required[str]
    max_tokens: typing.Required[int]
    messages: typing.Required[typing.Sequence[dict[str, typing.Any]]]
    metadata: dict[str, typing.Any]
    stop_sequences: list[str]
    system: str | list[dict[str, typing.Any]]
    temperature: float
    tool_choice: dict[str, typing.Any]
    tools: typing.Sequence[dict[str, typing.Any]]
    top_k: int
    top_p: float


MessageOutputs = typing.Any


class Request(TypedDict):
    custom_id: str
    params: MessageInputs


def AnthropicBridge(
    client: typing.Optional["AsyncAnthropic"] = None,
    *,
    graph_id: str = "LangGraphBatch",
    poll_interval_seconds: float = 30,
    should_submit: typing.Optional[
        typing.Callable[[list[typing.Any], typing.Any], BatchDecision]
    ] = None,
    max_batch_size: int | None = None,
    idle_flush_seconds: float | None = None,
    max_wait_seconds: float | None = None,
) -> CompiledBridge[MessageInputs, MessageOutputs]:
    handler = AnthropicHandler(client)
    return Bridge(
        handler.submit,
        handler.poll,
        graph_id=graph_id,
        __output_coercer__=handler.coerce_response,
        poll_interval_seconds=poll_interval_seconds,
        should_submit=should_submit,
        max_batch_size=max_batch_size,
        idle_flush_seconds=idle_flush_seconds,
        max_wait_seconds=max_wait_seconds,
    )


class AnthropicHandler:
    def __init__(self, client: typing.Optional["AsyncAnthropic"]):
        if client is None:
            from anthropic import AsyncAnthropic

            client = AsyncAnthropic()
        self.client = client
        self.coerce_response = lambda response: response

    async def submit(self, tasks: list[MessageInputs]) -> str:
        message_batch = await self.client.messages.batches.create(
            requests=[
                Request(
                    custom_id=str(index),
                    params=task,
                )
                for index, task in enumerate(tasks)
            ]
        )
        return message_batch.id

    async def poll(self, batch_id: str) -> typing.Optional[dict[str, typing.Any]]:
        message_batch = await self.client.messages.batches.retrieve(batch_id)
        if message_batch.processing_status != "ended":
            return None

        results = {}
        async for item in _aiter_results(
            self.client.messages.batches.results(batch_id)
        ):
            custom_id = _get(item, "custom_id")
            if custom_id is None:
                raise ValueError(
                    f"Batch {batch_id} returned a result without custom_id"
                )
            result = _get(item, "result")
            result_type = _get(result, "type")
            if result_type == "succeeded":
                results[custom_id] = _get(result, "message")
            else:
                results[custom_id] = {
                    "__langgraph_batch__": {
                        "kind": "exception",
                        "detail": json.dumps(_to_jsonable(result)),
                    }
                }
        return results


async def _aiter_results(value: typing.Any) -> typing.AsyncIterator[typing.Any]:
    if hasattr(value, "__await__"):
        value = await value
    if hasattr(value, "__aiter__"):
        async for item in value:
            yield item
    else:
        for item in value:
            yield item


def _get(value: typing.Any, key: str) -> typing.Any:
    if isinstance(value, dict):
        return value.get(key)
    return getattr(value, key, None)


def _to_jsonable(value: typing.Any) -> typing.Any:
    if isinstance(value, dict):
        return {key: _to_jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_to_jsonable(item) for item in value]
    if hasattr(value, "model_dump"):
        return value.model_dump()
    if hasattr(value, "__dict__"):
        return {
            key: _to_jsonable(item)
            for key, item in value.__dict__.items()
            if not key.startswith("_")
        }
    return value
