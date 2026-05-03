# AGENTS.md

This repo is LangGraph Batch: a LangGraph bridge that suspends caller tasks, submits
provider batch jobs, polls them later, and resumes the original tasks.

Start with [`docs/agents/README.md`](docs/agents/README.md). The agent docs
mirror the project tree and explain the contracts that are not obvious from the
code.

Before changing behavior, check the relevant leaf doc:

- core LangGraph mechanics: [`docs/agents/src/langgraph_batch/_base.md`](docs/agents/src/langgraph_batch/_base.md)
- scheduler contract: [`docs/agents/src/langgraph_batch/_scheduler.md`](docs/agents/src/langgraph_batch/_scheduler.md)
- PostgreSQL scheduler: [`docs/agents/src/langgraph_batch/_postgres.md`](docs/agents/src/langgraph_batch/_postgres.md)
- OpenAI adapter: [`docs/agents/src/langgraph_batch/_openai.md`](docs/agents/src/langgraph_batch/_openai.md)
- Anthropic adapter: [`docs/agents/src/langgraph_batch/_anthropic.md`](docs/agents/src/langgraph_batch/_anthropic.md)
- fake provider clients: [`docs/agents/tests/fake_platform_clients.md`](docs/agents/tests/fake_platform_clients.md)

Run `uv run pytest`, `uv run ruff check .`, and `uv run ruff format --check .`
before handing work back.
