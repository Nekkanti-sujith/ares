import os
import sys
import operator
from typing import Annotated, TypedDict

from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.postgres import PostgresSaver

from services.metrics import TASKS_RESUMED
from services.router.router import ModelRouter, MockModel, ClaudeModel, OpenAIModel

DB_URI = os.getenv("DB_URI", "postgresql://ares:ares@localhost:5432/ares")


# 1. The state
class AgentState(TypedDict):
    task: str
    completed_steps: Annotated[list[str], operator.add]
    results: Annotated[list[str], operator.add]


# 2. The model router: real models when USE_REAL_MODELS=true, mocks otherwise
if os.getenv("USE_REAL_MODELS") == "true":
    models = [
        ClaudeModel(os.getenv("CLAUDE_MODEL", "claude-haiku-5-5")),
        OpenAIModel(os.environ["OPENAI_MODEL"]),
        MockModel("qwen", failure_rate=0.0, latency=1),
    ]
    timeout = 40
else:
    models = [
        MockModel("claude", failure_rate=0.3, latency=3),
        MockModel("gpt-5", failure_rate=0.3, latency=3),
        MockModel("qwen", failure_rate=0.0, latency=3),
    ]
    timeout = 10

router = ModelRouter(models, timeout=timeout)


# 3. Prompts: each step builds on the previous step's output
STEP_PROMPTS = {
    "research": "List the key facts and questions needed to address this task:\n{task}",
    "analyze": "Analyze the main points and trade-offs.\nTask: {task}\nResearch notes: {prev}",
    "draft": "Write a concise answer, under 200 words.\nTask: {task}\nAnalysis: {prev}",
    "review": "Improve this draft for accuracy and clarity. Return only the final answer.\nTask: {task}\nDraft: {prev}",
}


# 4. One function that builds each step
def make_step(name: str):
    def step(state: AgentState):
        print(f"Running {name}...")
        prev = state["results"][-1] if state["results"] else ""
        prompt = STEP_PROMPTS[name].format(task=state["task"], prev=prev)
        output = router.invoke(prompt)
        print(f"  -> {output[:80]}...")
        return {"completed_steps": [name], "results": [output]}
    return step


# 5. The graph
builder = StateGraph(AgentState)
for name in ["research", "analyze", "draft", "review"]:
    builder.add_node(name, make_step(name))

builder.add_edge(START, "research")
builder.add_edge("research", "analyze")
builder.add_edge("analyze", "draft")
builder.add_edge("draft", "review")
builder.add_edge("review", END)


# 6. Run or resume a task
def run_task(graph, task_id: str, task: str):
    config = {"configurable": {"thread_id": task_id}}
    state = graph.get_state(config)
    if state.values:
        print(f"Resuming {task_id}, done so far: {state.values['completed_steps']}")
        TASKS_RESUMED.inc()
        return graph.invoke(None, config, durability="sync")
    print(f"Starting {task_id}")
    return graph.invoke(
        {"task": task, "completed_steps": [], "results": []},
        config,
        durability="sync",
    )


# 7. Manual run for testing
if __name__ == "__main__":
    task_id = sys.argv[1] if len(sys.argv) > 1 else "task-1"

    with PostgresSaver.from_conn_string(DB_URI) as checkpointer:
        checkpointer.setup()
        graph = builder.compile(checkpointer=checkpointer)
        result = run_task(graph, task_id, "test task")

    print("Done:", result)