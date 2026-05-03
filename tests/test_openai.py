import types

import pytest

from langgraph_batch._openai import OpenAIBridge, OpenAIHandler, patch_openai
from langgraph_batch.errors import BatchIngestException


class FakeBatches:
    def __init__(self, batch_obj: object):
        self.batch_obj = batch_obj

    async def retrieve(self, batch_id: str) -> object:
        assert batch_id == "batch-1"
        return self.batch_obj


class FakeFiles:
    def __init__(self, content: bytes):
        self._content = content

    async def content(self, file_id: str) -> object:
        assert file_id == "file-1"
        return types.SimpleNamespace(content=self._content)


def _handler(batch_obj: object, content: bytes = b"") -> OpenAIHandler:
    handler = OpenAIHandler.__new__(OpenAIHandler)
    handler.client = types.SimpleNamespace(
        batches=FakeBatches(batch_obj),
        files=FakeFiles(content),
    )
    return handler


def test_openai_public_helpers_expose_runtime_options() -> None:
    assert "thread_id" in patch_openai.__kwdefaults__
    assert "poll_interval_seconds" in patch_openai.__kwdefaults__
    assert "should_submit" in patch_openai.__kwdefaults__
    assert "poll_interval_seconds" in OpenAIBridge.__kwdefaults__
    assert "should_submit" in OpenAIBridge.__kwdefaults__


@pytest.mark.anyio
async def test_openai_poll_returns_none_for_incomplete_batches() -> None:
    handler = _handler(types.SimpleNamespace(status="in_progress"))

    assert await handler.poll("batch-1") is None


@pytest.mark.anyio
async def test_openai_poll_returns_results_by_custom_id() -> None:
    content = b"""
{"custom_id": "1", "response": {"body": {"value": "second"}}}
{"custom_id": "0", "response": {"body": {"value": "first"}}}
""".strip()
    handler = _handler(
        types.SimpleNamespace(status="completed", output_file_id="file-1"),
        content,
    )

    assert await handler.poll("batch-1") == {
        "0": {"value": "first"},
        "1": {"value": "second"},
    }


@pytest.mark.anyio
async def test_openai_poll_maps_request_errors_to_resumable_exceptions() -> None:
    handler = _handler(
        types.SimpleNamespace(status="completed", output_file_id="file-1"),
        b'{"custom_id": "0", "error": {"message": "bad request"}}',
    )

    assert await handler.poll("batch-1") == {
        "0": {
            "__langgraph_batch__": {
                "kind": "exception",
                "detail": '{"message": "bad request"}',
            }
        }
    }


@pytest.mark.anyio
async def test_openai_poll_rejects_completed_batch_without_output_file() -> None:
    handler = _handler(types.SimpleNamespace(status="completed", output_file_id=None))

    with pytest.raises(BatchIngestException, match="completed without an output file"):
        await handler.poll("batch-1")


@pytest.mark.anyio
async def test_openai_poll_rejects_output_without_custom_id() -> None:
    handler = _handler(
        types.SimpleNamespace(status="completed", output_file_id="file-1"),
        b'{"response": {"body": {"value": "missing id"}}}',
    )

    with pytest.raises(BatchIngestException, match="without custom_id"):
        await handler.poll("batch-1")
