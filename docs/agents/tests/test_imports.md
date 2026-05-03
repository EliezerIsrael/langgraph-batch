# `tests/test_imports.py`

This test protects the optional dependency boundary. The package root must be
importable without installing provider SDK extras.

When adding a provider wrapper to `langgraph_batch.__all__`, update this test and
keep the wrapper lazy. Importing `langgraph_batch` should not import `openai`,
`anthropic`, or any future provider SDK.

