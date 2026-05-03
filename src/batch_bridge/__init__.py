"""BatchBridge: A library for batch processing with LangGraph.

This library provides functionality for batching items and processing them in bulk,
integrating with LangGraph's interrupt semantics for efficient batch handling.
"""

from batch_bridge._base import Bridge, wait
from batch_bridge._scheduler import (
    DurableBatchBridgeScheduler,
    LocalGraphScheduler,
    register_graph,
    set_scheduler,
)


def patch_openai(*args, **kwargs):
    """Patch an OpenAI client to route chat completions through BatchBridge."""
    from batch_bridge._openai import patch_openai as _patch_openai

    return _patch_openai(*args, **kwargs)


def AnthropicBridge(*args, **kwargs):
    """Create a BatchBridge graph for Anthropic Message Batches."""
    from batch_bridge._anthropic import AnthropicBridge as _AnthropicBridge

    return _AnthropicBridge(*args, **kwargs)


def OpenAIBridge(*args, **kwargs):
    """Create a BatchBridge graph for OpenAI Batch API requests."""
    from batch_bridge._openai import OpenAIBridge as _OpenAIBridge

    return _OpenAIBridge(*args, **kwargs)


def PostgresScheduler(*args, **kwargs):
    """Create a durable PostgreSQL-backed scheduler."""
    from batch_bridge._postgres import PostgresScheduler as _PostgresScheduler

    return _PostgresScheduler(*args, **kwargs)


__all__ = [
    "AnthropicBridge",
    "Bridge",
    "DurableBatchBridgeScheduler",
    "LocalGraphScheduler",
    "OpenAIBridge",
    "PostgresScheduler",
    "patch_openai",
    "register_graph",
    "set_scheduler",
    "wait",
]
