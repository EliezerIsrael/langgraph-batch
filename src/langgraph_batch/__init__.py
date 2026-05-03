"""LangGraph Batch: A library for batch processing with LangGraph.

This library provides functionality for batching items and processing them in bulk,
integrating with LangGraph's interrupt semantics for efficient batch handling.
"""

from langgraph_batch._base import BatchPolicy, Bridge, wait
from langgraph_batch._scheduler import (
    DurableLangGraphBatchScheduler,
    LocalGraphScheduler,
    register_graph,
    set_scheduler,
)


def patch_openai(*args, **kwargs):
    """Patch an OpenAI client to route chat completions through LangGraph Batch."""
    from langgraph_batch._openai import patch_openai as _patch_openai

    return _patch_openai(*args, **kwargs)


def AnthropicBridge(*args, **kwargs):
    """Create a LangGraph Batch graph for Anthropic Message Batches."""
    from langgraph_batch._anthropic import AnthropicBridge as _AnthropicBridge

    return _AnthropicBridge(*args, **kwargs)


def OpenAIBridge(*args, **kwargs):
    """Create a LangGraph Batch graph for OpenAI Batch API requests."""
    from langgraph_batch._openai import OpenAIBridge as _OpenAIBridge

    return _OpenAIBridge(*args, **kwargs)


def PostgresScheduler(*args, **kwargs):
    """Create a durable PostgreSQL-backed scheduler."""
    from langgraph_batch._postgres import PostgresScheduler as _PostgresScheduler

    return _PostgresScheduler(*args, **kwargs)


__all__ = [
    "AnthropicBridge",
    "BatchPolicy",
    "Bridge",
    "DurableLangGraphBatchScheduler",
    "LocalGraphScheduler",
    "OpenAIBridge",
    "PostgresScheduler",
    "patch_openai",
    "register_graph",
    "set_scheduler",
    "wait",
]
