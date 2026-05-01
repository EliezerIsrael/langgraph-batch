def test_package_imports_without_openai_dependency() -> None:
    import batch_bridge

    assert batch_bridge.__all__ == ["Bridge", "wait", "patch_openai"]
