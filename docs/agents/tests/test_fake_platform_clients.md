# `tests/test_fake_platform_clients.py`

These are integration-style tests for provider adapters against delayed fake
platform clients.

They intentionally poll too early first and assert `None`, then sleep past the
fake readiness delay and assert completed results. This prevents adapters from
accidentally treating batch creation as synchronous completion.

The expected results are verbose on purpose. They document the normalized result
payload that the provider adapter hands to `_base._map_results_to_origins`.

Keep delays short but non-zero. If tests become flaky, prefer increasing the
post-delay sleep slightly over removing the early poll.

