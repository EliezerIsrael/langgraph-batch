import runpy


def test_local_graph_example_runs() -> None:
    runpy.run_path("examples/examples/local_graph.py", run_name="__main__")
