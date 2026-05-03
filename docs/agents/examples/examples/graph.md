# `examples/examples/graph.py`

The example patches an `AsyncOpenAI` client at module import time because
LangGraph deployments may reload or resume graph code across process lifetime
boundaries. Keeping the patched client global helps the graph keep using the
same bridge behavior after restarts.

The graph is intentionally minimal. It is not a validation surface for
production auth, model configuration, or prompt formatting.

It now uses a checkpointer and registers the caller graph because local
LangGraph Batch execution depends on LangGraph interrupts and explicit graph
registration.
