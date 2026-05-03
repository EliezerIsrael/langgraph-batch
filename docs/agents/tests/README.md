# `tests`

The test suite is both regression coverage and executable documentation for the
runtime assumptions.

## Layers

- `test_base.py`: provider-neutral core semantics.
- `test_openai.py`: OpenAI parser edge cases.
- `fake_platform_clients.py`: delayed provider API fakes.
- `test_fake_platform_clients.py`: submit/poll lifecycle against those fakes.
- `test_imports.py`: optional dependency boundaries.
- `test_local_langgraph.py`: local LangGraph interrupt/resume integration.
- `test_postgres_scheduler.py`: durable poll job restart path.
- `conftest.py`: AnyIO backend pinning.

When adding a provider, add parser-level unit tests and fake-client lifecycle
tests. The fake should prove delayed readiness and out-of-order results.

PostgreSQL tests default to `postgresql://localhost:5432/postgres` and can be
overridden with `BATCH_BRIDGE_POSTGRES_DSN`. They skip when PostgreSQL is not
available.
