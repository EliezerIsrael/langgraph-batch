# `tests/test_openai.py`

These tests exercise `OpenAIHandler.poll` without the larger fake platform
client. They are small unit tests for result parsing edge cases:

- incomplete batches return `None`;
- unordered JSONL output maps by `custom_id`;
- per-request errors become out-of-band exception payloads;
- completed batches without `output_file_id` fail loudly;
- output lines without `custom_id` fail loudly.

Use these tests for parser changes. Use `test_fake_platform_clients.py` when the
submit/poll lifecycle or fake provider behavior matters.

