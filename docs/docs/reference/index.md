---
title: Reference
description: API reference for LangGraph Batch
---

# API Reference

## Public API

::: langgraph_batch
    options:
      members:
        - BatchPolicy
        - Bridge
        - OpenAIBridge
        - AnthropicBridge
        - patch_openai
        - LocalGraphScheduler
        - PostgresScheduler
        - DurableLangGraphBatchScheduler
        - register_graph
        - set_scheduler
        - wait

## Errors

::: langgraph_batch.errors
    options:
      members:
        - BatchIngestException
