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
- `conftest.py`: AnyIO backend pinning.

When adding a provider, add parser-level unit tests and fake-client lifecycle
tests. The fake should prove delayed readiness and out-of-order results.
