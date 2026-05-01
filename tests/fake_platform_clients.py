from __future__ import annotations

import json
import time
import types
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any


@dataclass
class _StoredOpenAIBatch:
    id: str
    input_file_id: str
    endpoint: str
    started_at: float
    ready_after_seconds: float
    output_file_id: str | None = None


class FakeOpenAIPlatformClient:
    def __init__(
        self,
        *,
        ready_after_seconds: float = 0.05,
        failed_custom_ids: set[str] | None = None,
    ) -> None:
        self.ready_after_seconds = ready_after_seconds
        self.failed_custom_ids = failed_custom_ids or set()
        self._files: dict[str, bytes] = {}
        self._batches: dict[str, _StoredOpenAIBatch] = {}
        self.files = _FakeOpenAIFiles(self)
        self.batches = _FakeOpenAIBatches(self)

    def _create_batch(self, input_file_id: str, endpoint: str) -> types.SimpleNamespace:
        batch_id = f"batch_{len(self._batches) + 1}"
        self._batches[batch_id] = _StoredOpenAIBatch(
            id=batch_id,
            input_file_id=input_file_id,
            endpoint=endpoint,
            started_at=time.monotonic(),
            ready_after_seconds=self.ready_after_seconds,
        )
        return self._batch_response(self._batches[batch_id])

    def _retrieve_batch(self, batch_id: str) -> types.SimpleNamespace:
        return self._batch_response(self._batches[batch_id])

    def _batch_response(self, batch: _StoredOpenAIBatch) -> types.SimpleNamespace:
        ready = time.monotonic() - batch.started_at >= batch.ready_after_seconds
        if ready and batch.output_file_id is None:
            batch.output_file_id = self._write_output_file(batch)
        return types.SimpleNamespace(
            id=batch.id,
            object="batch",
            endpoint=batch.endpoint,
            status="completed" if ready else "in_progress",
            output_file_id=batch.output_file_id,
            error_file_id=None,
        )

    def _write_output_file(self, batch: _StoredOpenAIBatch) -> str:
        requests = [
            json.loads(line)
            for line in self._files[batch.input_file_id].decode("utf-8").splitlines()
            if line.strip()
        ]
        lines = []
        for request in reversed(requests):
            custom_id = request["custom_id"]
            if custom_id in self.failed_custom_ids:
                payload = {
                    "id": f"batch_req_{custom_id}",
                    "custom_id": custom_id,
                    "response": None,
                    "error": {
                        "code": "request_timeout",
                        "message": f"request {custom_id} timed out",
                    },
                }
            else:
                payload = {
                    "id": f"batch_req_{custom_id}",
                    "custom_id": custom_id,
                    "response": {
                        "status_code": 200,
                        "request_id": f"req_{custom_id}",
                        "body": _openai_chat_completion(custom_id, request["body"]),
                    },
                    "error": None,
                }
            lines.append(json.dumps(payload))
        file_id = f"file_output_{len(self._files) + 1}"
        self._files[file_id] = "\n".join(lines).encode("utf-8")
        return file_id


class _FakeOpenAIFiles:
    def __init__(self, client: FakeOpenAIPlatformClient) -> None:
        self.client = client

    async def create(self, *, file: Any, purpose: str) -> types.SimpleNamespace:
        assert purpose == "batch"
        file_id = f"file_input_{len(self.client._files) + 1}"
        file.seek(0)
        self.client._files[file_id] = file.read()
        return types.SimpleNamespace(id=file_id, purpose=purpose)

    async def content(self, file_id: str) -> types.SimpleNamespace:
        return types.SimpleNamespace(content=self.client._files[file_id])


class _FakeOpenAIBatches:
    def __init__(self, client: FakeOpenAIPlatformClient) -> None:
        self.client = client

    async def create(
        self,
        *,
        input_file_id: str,
        endpoint: str,
        completion_window: str,
        metadata: dict[str, str],
    ) -> types.SimpleNamespace:
        assert completion_window == "24h"
        assert metadata
        return self.client._create_batch(input_file_id, endpoint)

    async def retrieve(self, batch_id: str) -> types.SimpleNamespace:
        return self.client._retrieve_batch(batch_id)


@dataclass
class _StoredAnthropicBatch:
    id: str
    requests: list[dict[str, Any]]
    started_at: float
    ready_after_seconds: float


class FakeAnthropicPlatformClient:
    def __init__(
        self,
        *,
        ready_after_seconds: float = 0.05,
        errored_custom_ids: set[str] | None = None,
    ) -> None:
        self.ready_after_seconds = ready_after_seconds
        self.errored_custom_ids = errored_custom_ids or set()
        self._batches: dict[str, _StoredAnthropicBatch] = {}
        self.messages = types.SimpleNamespace(
            batches=_FakeAnthropicMessageBatches(self)
        )

    def _create_batch(
        self, requests: Sequence[dict[str, Any]]
    ) -> types.SimpleNamespace:
        batch_id = f"msgbatch_{len(self._batches) + 1}"
        self._batches[batch_id] = _StoredAnthropicBatch(
            id=batch_id,
            requests=list(requests),
            started_at=time.monotonic(),
            ready_after_seconds=self.ready_after_seconds,
        )
        return self._batch_response(self._batches[batch_id])

    def _retrieve_batch(self, batch_id: str) -> types.SimpleNamespace:
        return self._batch_response(self._batches[batch_id])

    def _batch_response(self, batch: _StoredAnthropicBatch) -> types.SimpleNamespace:
        ready = time.monotonic() - batch.started_at >= batch.ready_after_seconds
        errored = len(
            [
                request
                for request in batch.requests
                if request["custom_id"] in self.errored_custom_ids
            ]
        )
        succeeded = len(batch.requests) - errored
        return types.SimpleNamespace(
            id=batch.id,
            type="message_batch",
            processing_status="ended" if ready else "in_progress",
            request_counts={
                "processing": 0 if ready else len(batch.requests),
                "succeeded": succeeded if ready else 0,
                "errored": errored if ready else 0,
                "canceled": 0,
                "expired": 0,
            },
            ended_at="2024-09-24T18:38:24.100435Z" if ready else None,
            results_url=(
                f"https://api.anthropic.com/v1/messages/batches/{batch.id}/results"
                if ready
                else None
            ),
        )

    async def _results(self, batch_id: str) -> list[dict[str, Any]]:
        batch = self._batches[batch_id]
        if self._batch_response(batch).processing_status != "ended":
            raise RuntimeError("results are not available until batch processing ends")
        results = []
        for request in reversed(batch.requests):
            custom_id = request["custom_id"]
            if custom_id in self.errored_custom_ids:
                result = {
                    "type": "errored",
                    "error": {
                        "type": "invalid_request_error",
                        "message": f"request {custom_id} failed",
                    },
                }
            else:
                result = {
                    "type": "succeeded",
                    "message": _anthropic_message(custom_id, request["params"]),
                }
            results.append({"custom_id": custom_id, "result": result})
        return results


class _FakeAnthropicMessageBatches:
    def __init__(self, client: FakeAnthropicPlatformClient) -> None:
        self.client = client

    async def create(
        self, *, requests: Sequence[dict[str, Any]]
    ) -> types.SimpleNamespace:
        return self.client._create_batch(requests)

    async def retrieve(self, batch_id: str) -> types.SimpleNamespace:
        return self.client._retrieve_batch(batch_id)

    async def results(self, batch_id: str) -> list[dict[str, Any]]:
        return await self.client._results(batch_id)


def _openai_chat_completion(custom_id: str, body: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": f"chatcmpl_{custom_id}",
        "object": "chat.completion",
        "model": body["model"],
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": f"fake openai response {custom_id}",
                },
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": 1,
            "completion_tokens": 1,
            "total_tokens": 2,
        },
    }


def _anthropic_message(custom_id: str, params: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": f"msg_{custom_id}",
        "type": "message",
        "role": "assistant",
        "model": params["model"],
        "content": [
            {
                "type": "text",
                "text": f"fake anthropic response {custom_id}",
            }
        ],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {
            "input_tokens": 1,
            "output_tokens": 1,
        },
    }
