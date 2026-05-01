# `tests/test_imports.py`

This test protects the optional dependency boundary. The package root must be
importable without installing provider SDK extras.

When adding a provider wrapper to `batch_bridge.__all__`, update this test and
keep the wrapper lazy. Importing `batch_bridge` should not import `openai`,
`anthropic`, or any future provider SDK.

