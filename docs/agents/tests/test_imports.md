# `tests/test_imports.py`

This test protects the optional dependency boundary. The package root must be
importable without installing provider SDK extras.

When adding a public export to `langgraph_batch.__all__`, update this test. Keep
provider/runtime wrappers lazy. Importing `langgraph_batch` should not import
`openai`, `anthropic`, `psycopg`, or any future optional dependency.
