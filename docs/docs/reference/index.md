---
title: Reference
description: API reference for BatchBridge
---

# API Reference

## Public API

::: batch_bridge
    options:
      members:
        - Bridge
        - OpenAIBridge
        - AnthropicBridge
        - patch_openai
        - LocalGraphScheduler
        - PostgresScheduler
        - DurableBatchBridgeScheduler
        - register_graph
        - set_scheduler
        - wait

## Errors

::: batch_bridge.errors
    options:
      members:
        - BatchIngestException
