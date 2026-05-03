from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import StateGraph
from openai import AsyncOpenAI
from typing_extensions import Annotated, TypedDict

from langgraph_batch import patch_openai, register_graph

# This MUST be defined at the global level if you want
# it to still work through server revisions / restarts / etc.
client = patch_openai(
    AsyncOpenAI(),
    graph_id="openai-langgraph-batch",
    thread_id="shared-openai-batch-queue",
)


class State(TypedDict):
    messages: Annotated[list[dict], lambda x, y: x + y]


async def my_model(state: State):
    result = await client.chat.completions.create(
        model="gpt-4o-mini", messages=state["messages"]
    )
    return {"messages": [result]}


graph = (
    StateGraph(State)
    .add_node(my_model)
    .add_edge("__start__", "my_model")
    .compile(checkpointer=InMemorySaver())
)
register_graph("openai-example", graph)
