# `examples/examples/local_graph.py`

This is the public getting-started example and is covered by
`tests/test_examples.py`. Keep it runnable without network access or API keys.

The example intentionally uses:

- `LocalGraphScheduler` plus `register_graph` to show local execution;
- a fake delayed provider to exercise polling rather than immediate responses;
- a shared bridge `thread_id` to make the batching behavior visible;
- two parallel LangGraph nodes so one caller run produces one provider batch.

If scheduler or `Bridge.wait(...)` semantics change, update this example before
updating prose docs.
