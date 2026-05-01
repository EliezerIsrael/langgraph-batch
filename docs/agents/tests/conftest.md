# `tests/conftest.py`

The suite pins AnyIO to the `asyncio` backend. BatchBridge's implementation uses
`asyncio` primitives directly, so running these tests under other AnyIO backends
would add noise without proving a supported runtime mode.

