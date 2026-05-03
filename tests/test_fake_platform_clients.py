import asyncio

import pytest

from langgraph_batch._anthropic import AnthropicBridge, AnthropicHandler
from langgraph_batch._openai import OpenAIHandler
from tests.fake_platform_clients import (
    FakeAnthropicPlatformClient,
    FakeOpenAIPlatformClient,
)


def test_anthropic_bridge_exposes_runtime_options() -> None:
    assert "poll_interval_seconds" in AnthropicBridge.__kwdefaults__
    assert "should_submit" in AnthropicBridge.__kwdefaults__


@pytest.mark.anyio
async def test_fake_openai_batch_requires_real_delay_before_results() -> None:
    client = FakeOpenAIPlatformClient(ready_after_seconds=0.03)
    handler = OpenAIHandler.__new__(OpenAIHandler)
    handler.client = client

    batch_id = await handler.submit(
        [
            {
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "first"}],
            },
            {
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "second"}],
            },
        ]
    )

    assert await handler.poll(batch_id) is None
    await asyncio.sleep(0.04)

    assert await handler.poll(batch_id) == {
        "0": {
            "id": "chatcmpl_0",
            "object": "chat.completion",
            "model": "gpt-4o-mini",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "fake openai response 0",
                    },
                    "finish_reason": "stop",
                }
            ],
            "usage": {
                "prompt_tokens": 1,
                "completion_tokens": 1,
                "total_tokens": 2,
            },
        },
        "1": {
            "id": "chatcmpl_1",
            "object": "chat.completion",
            "model": "gpt-4o-mini",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "fake openai response 1",
                    },
                    "finish_reason": "stop",
                }
            ],
            "usage": {
                "prompt_tokens": 1,
                "completion_tokens": 1,
                "total_tokens": 2,
            },
        },
    }


@pytest.mark.anyio
async def test_fake_openai_batch_surfaces_per_request_errors() -> None:
    client = FakeOpenAIPlatformClient(
        ready_after_seconds=0.01,
        failed_custom_ids={"1"},
    )
    handler = OpenAIHandler.__new__(OpenAIHandler)
    handler.client = client

    batch_id = await handler.submit(
        [
            {
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "ok"}],
            },
            {
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "fail"}],
            },
        ]
    )
    await asyncio.sleep(0.02)

    assert (await handler.poll(batch_id))["1"] == {
        "__langgraph_batch__": {
            "kind": "exception",
            "detail": '{"code": "request_timeout", "message": "request 1 timed out"}',
        }
    }


@pytest.mark.anyio
async def test_fake_anthropic_batch_requires_real_delay_before_results() -> None:
    client = FakeAnthropicPlatformClient(ready_after_seconds=0.03)
    handler = AnthropicHandler(client)

    batch_id = await handler.submit(
        [
            {
                "model": "claude-3-7-sonnet-20250219",
                "max_tokens": 128,
                "messages": [{"role": "user", "content": "first"}],
            },
            {
                "model": "claude-3-7-sonnet-20250219",
                "max_tokens": 128,
                "messages": [{"role": "user", "content": "second"}],
            },
        ]
    )

    assert await handler.poll(batch_id) is None
    await asyncio.sleep(0.04)

    assert await handler.poll(batch_id) == {
        "0": {
            "id": "msg_0",
            "type": "message",
            "role": "assistant",
            "model": "claude-3-7-sonnet-20250219",
            "content": [
                {
                    "type": "text",
                    "text": "fake anthropic response 0",
                }
            ],
            "stop_reason": "end_turn",
            "stop_sequence": None,
            "usage": {
                "input_tokens": 1,
                "output_tokens": 1,
            },
        },
        "1": {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "model": "claude-3-7-sonnet-20250219",
            "content": [
                {
                    "type": "text",
                    "text": "fake anthropic response 1",
                }
            ],
            "stop_reason": "end_turn",
            "stop_sequence": None,
            "usage": {
                "input_tokens": 1,
                "output_tokens": 1,
            },
        },
    }


@pytest.mark.anyio
async def test_fake_anthropic_batch_surfaces_per_request_errors() -> None:
    client = FakeAnthropicPlatformClient(
        ready_after_seconds=0.01,
        errored_custom_ids={"0"},
    )
    handler = AnthropicHandler(client)

    batch_id = await handler.submit(
        [
            {
                "model": "claude-3-7-sonnet-20250219",
                "max_tokens": 128,
                "messages": [{"role": "user", "content": "fail"}],
            }
        ]
    )
    await asyncio.sleep(0.02)

    assert await handler.poll(batch_id) == {
        "0": {
            "__langgraph_batch__": {
                "kind": "exception",
                "detail": (
                    '{"type": "errored", "error": {"type": "invalid_request_error", '
                    '"message": "request 0 failed"}}'
                ),
            }
        }
    }
