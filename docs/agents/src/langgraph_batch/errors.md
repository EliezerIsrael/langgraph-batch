# `src/langgraph_batch/errors.py`

`BatchIngestException` represents failures that should be reported back to every
origin in a provider batch.

Provider adapters should raise this for batch-level failures such as:

- provider batch failed validation;
- completed batch has no usable result file;
- result file cannot be parsed into `custom_id` keyed outputs.

Per-request provider failures should usually become out-of-band exception
payloads keyed to only that request, not `BatchIngestException`, because other
requests in the same batch may have succeeded.

