# `tests/test_base.py`

These tests cover LangGraph Batch core invariants that are easy to regress while
changing reducers or polling behavior.

Important cases:

- reducers append, clear, and remove without replacing unrelated state;
- first submit is allowed when `last_submit_time is None`;
- custom `should_submit` may be sync or async;
- mapping results are matched by key, not by provider output order;
- missing task results become per-task out-of-band exceptions;
- batch-level exceptions are broadcast to every origin.

If `_base.py` behavior changes, update these tests before touching provider
tests. Provider tests should not compensate for broken core mapping semantics.

