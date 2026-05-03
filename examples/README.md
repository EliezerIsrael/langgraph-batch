# LangGraph Batch Examples

## Local LangGraph Example

`examples/local_graph.py` is the recommended first example. It uses a fake
delayed provider and a local LangGraph graph, so it does not require API keys.

Run it from the repository root:

```bash
uv run python examples/examples/local_graph.py
```

It demonstrates:

- constructing a `Bridge` from `submit` and `poll` functions;
- registering a local caller graph with `register_graph`;
- using a shared bridge queue with `thread_id=...`;
- batching two parallel LangGraph node calls into one provider batch;
- draining delayed poll/resume work in a script.

## OpenAI Graph Sketch

`examples/graph.py` shows the shape of a patched OpenAI client inside a
LangGraph node. It is intentionally minimal and expects OpenAI credentials if
you execute it against the real API.
