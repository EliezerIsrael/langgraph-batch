# `tests/test_local_langgraph.py`

These tests prove LangGraph Batch can run against local LangGraph graphs without
LangGraph Platform SDKs.

The variable-call test runs several caller threads through branching graph paths
with zero, one, two, or three `bridge.wait(...)` calls. Some calls happen
sequentially inside one LangGraph node, so the test covers LangGraph's
order-based interrupt resume behavior as well as LangGraph Batch's batching. It
verifies that derived bridge thread ids keep independent caller runs from
contaminating each other and that no caller is left parked on a hidden
interrupt.

The parallel-interrupt test fans out to two nodes and uses a `should_submit`
callback that waits for two queued tasks. This protects local scheduler
serialization: concurrent submits to the same bridge thread must accumulate in
one batch rather than racing into separate state snapshots.

Both tests use delayed polling and out-of-order result mappings, so they cover
the same provider assumptions as the fake platform clients while exercising
real LangGraph interrupt/resume mechanics.
