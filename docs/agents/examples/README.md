# `examples`

Examples are smoke-level deployment references, not exhaustive integration
tests. Keep them small and aligned with public API names.

`examples/examples/local_graph.py` is the first-user path and should remain
runnable in CI without credentials.

If a provider adapter changes public construction or patching behavior, update
the example and the related agent docs together.
