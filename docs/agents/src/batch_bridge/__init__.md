# `src/batch_bridge/__init__.py`

The package root intentionally exposes convenience wrappers while preserving
optional dependency boundaries.

Keep provider imports lazy. `import batch_bridge` must not require `openai` or
`anthropic`. `PostgresScheduler` must also keep `psycopg` optional. Import
optional-runtime modules inside wrapper functions only.

Public exports currently include:

- `Bridge`
- `wait`
- `patch_openai`
- `OpenAIBridge`
- `AnthropicBridge`
- `LocalGraphScheduler`
- `PostgresScheduler`
- `DurableBatchBridgeScheduler`
- `register_graph`
- `set_scheduler`

If a new provider or optional runtime is added, expose it here only through a
lazy wrapper and add an import test that passes without installing the optional
dependency.
