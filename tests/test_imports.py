def test_package_imports_without_openai_dependency() -> None:
    import batch_bridge

    assert batch_bridge.__all__ == [
        "AnthropicBridge",
        "Bridge",
        "DurableBatchBridgeScheduler",
        "LocalGraphScheduler",
        "OpenAIBridge",
        "PostgresScheduler",
        "patch_openai",
        "register_graph",
        "set_scheduler",
        "wait",
    ]
