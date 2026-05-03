from __future__ import annotations

import functools
import io
import json
import typing

from typing_extensions import TypedDict

from langgraph_batch._base import BatchDecision, Bridge, CompiledBridge
from langgraph_batch.errors import BatchIngestException

if typing.TYPE_CHECKING:
    from openai import AsyncOpenAI
    from openai.types import ChatModel
    from openai.types.chat import (
        ChatCompletion,
        ChatCompletionAudioParam,
        ChatCompletionMessageParam,
        ChatCompletionModality,
        ChatCompletionPredictionContentParam,
        ChatCompletionReasoningEffort,
        ChatCompletionToolChoiceOptionParam,
        ChatCompletionToolParam,
    )
    from openai.types.chat.completion_create_params import (
        ResponseFormat,
    )

    CompletionOutputs = ChatCompletion
else:
    CompletionOutputs = typing.Any


class CompletionInputs(TypedDict, total=False):
    messages: typing.Required[typing.Sequence["ChatCompletionMessageParam"]]
    model: typing.Required[typing.Union[str, "ChatModel"]]
    audio: typing.Optional["ChatCompletionAudioParam"]
    frequency_penalty: typing.Optional[float]
    logit_bias: typing.Optional[dict[str, int]]
    logprobs: typing.Optional[bool]
    max_completion_tokens: typing.Optional[int]
    max_tokens: typing.Optional[int]
    metadata: typing.Optional[dict[str, str]]
    modalities: typing.Optional[list["ChatCompletionModality"]]
    n: typing.Optional[int]
    parallel_tool_calls: bool
    prediction: typing.Optional["ChatCompletionPredictionContentParam"]
    presence_penalty: typing.Optional[float]
    reasoning_effort: "ChatCompletionReasoningEffort"
    response_format: "ResponseFormat"
    seed: typing.Optional[int]
    service_tier: typing.Optional[typing.Literal["auto", "default"]]
    stop: typing.Union[typing.Optional[str], list[str]]
    store: typing.Optional[bool]
    temperature: typing.Optional[float]
    tool_choice: "ChatCompletionToolChoiceOptionParam"
    tools: typing.Sequence["ChatCompletionToolParam"]
    top_logprobs: typing.Optional[int]
    top_p: typing.Optional[float]
    user: str


class Task(TypedDict, total=False):
    custom_id: str
    method: str
    url: str
    body: CompletionInputs


def patch_openai(
    client: typing.Optional["AsyncOpenAI"] = None,
    *,
    graph_id: str = "LangGraphBatch",
    thread_id: str | None = None,
    poll_interval_seconds: float = 30,
    should_submit: typing.Optional[
        typing.Callable[[list[typing.Any], typing.Any], BatchDecision]
    ] = None,
    max_batch_size: int | None = None,
    idle_flush_seconds: float | None = None,
    max_wait_seconds: float | None = None,
) -> AsyncOpenAI:
    from openai import AsyncOpenAI
    from openai._types import NotGiven

    if client is None:
        client = AsyncOpenAI()
    bridge = OpenAIBridge(
        client,
        graph_id=graph_id,
        poll_interval_seconds=poll_interval_seconds,
        should_submit=should_submit,
        max_batch_size=max_batch_size,
        idle_flush_seconds=idle_flush_seconds,
        max_wait_seconds=max_wait_seconds,
    )

    @functools.wraps(client.chat.completions.create)
    async def async_openai_completions(
        *args: typing.Any,
        **kwargs: typing.Any,
    ) -> typing.Any:
        to_send = {k: v for k, v in kwargs.items() if not isinstance(v, NotGiven)}
        return await bridge.wait(CompletionInputs(**to_send), thread_id=thread_id)

    client.chat.completions.create = async_openai_completions

    return client


def OpenAIBridge(
    client: typing.Optional["AsyncOpenAI"] = None,
    *,
    graph_id: str = "LangGraphBatch",
    poll_interval_seconds: float = 30,
    should_submit: typing.Optional[
        typing.Callable[[list[typing.Any], typing.Any], BatchDecision]
    ] = None,
    max_batch_size: int | None = None,
    idle_flush_seconds: float | None = None,
    max_wait_seconds: float | None = None,
) -> CompiledBridge[CompletionInputs, CompletionOutputs]:
    handler = OpenAIHandler(client)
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


class OpenAIHandler:
    def __init__(self, client: typing.Optional["AsyncOpenAI"]):
        from openai import AsyncOpenAI
        from openai.types.chat import ChatCompletion

        if client is None:
            client = AsyncOpenAI()
        self.client = client
        self.coerce_response = lambda response: ChatCompletion(**response)

    async def submit(self, tasks: list[CompletionInputs]) -> str:
        """
        Submits a batch of tasks to OpenAI using an in-memory JSONL file.

        Args:
            tasks: Chat completion request payloads to submit.

        Returns:
            str: The created batch ID from the API.
        """
        # Create in-memory JSONL string from tasks
        # Task is a list of messages
        jsonl_str = "\n".join(
            json.dumps(
                Task(
                    custom_id=str(i),
                    method="POST",
                    url="/v1/chat/completions",
                    body=task,
                )
            )
            for i, task in enumerate(tasks)
        )
        jsonl_bytes = jsonl_str.encode("utf-8")
        in_memory_file = io.BytesIO(jsonl_bytes)
        in_memory_file.name = "batch.jsonl"

        # Upload the in-memory file for batch processing
        batch_input_file = await self.client.files.create(
            file=in_memory_file, purpose="batch"
        )
        batch_input_file_id = batch_input_file.id

        # Create the batch job with a 24h completion window
        batch_object = await self.client.batches.create(
            input_file_id=batch_input_file_id,
            endpoint="/v1/chat/completions",
            completion_window="24h",
            metadata={"description": "nightly eval job"},
        )

        return batch_object.id

    async def poll(self, batch_id: str) -> typing.Optional[dict[str, typing.Any]]:
        """
            Polls a batch job and, if complete, retrieves and parses the results.

            Args:
            batch_id (str): The ID of the batch job to poll.

        Returns:
            Result payloads keyed by OpenAI custom_id if the job is complete;
            otherwise, None.
        """
        batch_obj = await self.client.batches.retrieve(batch_id)
        if batch_obj.status == "failed":
            raise BatchIngestException(f"Batch {batch_id} failed")
        if batch_obj.status != "completed":
            return None

        result_file_id = batch_obj.output_file_id
        if result_file_id is None:
            raise BatchIngestException(
                f"Batch {batch_id} completed without an output file"
            )
        result_content = (await self.client.files.content(result_file_id)).content

        # Parse JSONL content by custom_id. OpenAI batch output ordering is not a
        # contract callers should rely on.
        results = {}
        for line in result_content.decode("utf-8").splitlines():
            if line.strip():
                data = json.loads(line)
                custom_id = data.get("custom_id")
                if custom_id is None:
                    raise BatchIngestException(
                        f"Batch {batch_id} returned a line without custom_id"
                    )
                if (response := data.get("response")) and (
                    body := response.get("body")
                ):
                    results[custom_id] = body
                elif error := data.get("error"):
                    results[custom_id] = {
                        "__langgraph_batch__": {
                            "kind": "exception",
                            "detail": json.dumps(error),
                        }
                    }
                else:
                    results[custom_id] = data
        return results
