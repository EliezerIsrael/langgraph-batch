def test_package_imports_without_openai_dependency() -> None:
    import langgraph_batch

    assert langgraph_batch.__all__ == [
        "AnthropicBridge",
        "BatchPolicy",
        "Bridge",
        "DurableLangGraphBatchScheduler",
        "LocalGraphScheduler",
        "OpenAIBridge",
        "PostgresScheduler",
        "patch_openai",
        "register_graph",
        "set_scheduler",
        "wait",
    ]
