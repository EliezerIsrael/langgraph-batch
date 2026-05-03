# `langgraph.json`

The top-level LangGraph config is a deployment smoke target for this repo. It
should reference files that actually exist in this project.

Current behavior:

- installs the root package and examples package;
- exposes the example `chat` graph;
- reads environment from `.env`.

Do not add unrelated graph ids from upstream/source projects. A stale
`langgraph.json` makes deployment fail before LangGraph Batch code is exercised.

