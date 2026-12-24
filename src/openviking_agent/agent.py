"""LangGraph agent for agentic RAG over OpenViking.

The graph is the classic ReAct loop built explicitly (``agent`` <-> ``tools``)
instead of through ``langgraph.prebuilt.create_react_agent``, which is
deprecated in LangGraph 1.x in favour of ``langchain.agents.create_agent`` (the
``langchain`` package is not a dependency of this project).
"""

from __future__ import annotations

import json
import os
from collections.abc import Sequence
from typing import Annotated, TypedDict

from dotenv import load_dotenv
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AnyMessage, HumanMessage, SystemMessage
from langchain_core.tools import BaseTool
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.graph.state import CompiledStateGraph
from langgraph.prebuilt import ToolNode, tools_condition

from .viking_tools import ALL_TOOLS

# Both the OpenViking and the LLM settings come from the repo-root .env.
load_dotenv()

# Model turns allowed before the agent is forced to answer without tools.
MAX_STEPS = 16

FINALIZE_PROMPT = (
    "Stop searching. Using the evidence above, answer the question now with the "
    "short final answer only, or 'Insufficient information.' if the evidence "
    "does not cover it."
)

SYSTEM_PROMPT = (
    "You are a research assistant for the OpenViking document corpus "
    "(MultiHopRAG news articles, addressed with viking:// URIs). You must search "
    "before you answer.\n"
    "\n"
    "Tools:\n"
    "- keyword_search(query, k, target_uri): BM25 recall over the whole corpus. "
    "Start here.\n"
    "- browse(uri, limit): list a folder's children. The default lists the six "
    "categories under viking://resources/multihoprag.\n"
    "- read_summary(uri, layer): L0 abstract (~200 characters) or L1 overview of "
    "a document or folder. Accepts a file URI from keyword_search.\n"
    "- viking_grep(uri, pattern): find a fact, name or number inside a "
    "document.\n"
    "- read_file(uri, offset, limit): read a document; page with offset when "
    "cut.\n"
    "\n"
    "Workflow: keyword_search to find candidate documents. Before read_file on a "
    "document, call read_summary on it: the abstract is ~200 characters where "
    "the article is ~10,000, so it tells you whether the read is worth it. Use "
    "browse when you need to see what a category contains.\n"
    "\n"
    "Always call at least one tool before answering. Most questions need "
    "evidence from two or more documents, so keep searching until you have it. "
    "Do not repeat a search you have already run: if you have enough evidence, "
    "answer. Cite the viking:// URI of every document you rely on.\n"
    "\n"
    "Answer with the short final answer only (a name, a date, yes/no, ...) and "
    "no explanation. Reply 'Insufficient information.' only after your searches "
    "returned nothing relevant."
)


class AgentState(TypedDict):
    """Graph state: the running conversation."""

    messages: Annotated[list[AnyMessage], add_messages]


def _should_finalize(messages: Sequence[AnyMessage]) -> bool:
    """True when the model is looping and must be forced to answer.

    The flash models behind the router sometimes repeat the same search instead
    of answering. After ``MAX_STEPS`` model turns, or as soon as a tool call
    repeats an earlier identical one, the next turn is made without tools so the
    run ends with an answer instead of a recursion error.
    """
    turns = [message for message in messages if isinstance(message, AIMessage)]
    if len(turns) >= MAX_STEPS:
        return True
    calls = [
        (call["name"], json.dumps(call["args"], sort_keys=True, default=str))
        for turn in turns
        for call in turn.tool_calls
    ]
    return len(calls) >= 2 and calls[-1] in calls[:-1]


# Per-call output-token ceiling, used unless LLM_MAX_OUTPUT_TOKENS overrides it.
MAX_OUTPUT_TOKENS = 2048


def _max_output_tokens() -> int:
    raw = os.getenv("LLM_MAX_OUTPUT_TOKENS")
    if not raw:
        return MAX_OUTPUT_TOKENS
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(
            f"LLM_MAX_OUTPUT_TOKENS must be an integer, got {raw!r}."
        ) from exc
    if value <= 0:
        raise RuntimeError("LLM_MAX_OUTPUT_TOKENS must be positive.")
    return value


def make_model() -> ChatOpenAI:
    """Build the chat model from ``LLM_URL``, ``LLM_API_KEY`` and ``MODEL``."""
    settings = {
        "LLM_URL": os.getenv("LLM_URL"),
        "LLM_API_KEY": os.getenv("LLM_API_KEY"),
        "MODEL": os.getenv("MODEL"),
    }
    missing = [name for name, value in settings.items() if not value]
    if missing:
        raise RuntimeError(
            f"Missing environment variable(s): {', '.join(missing)}. "
            "Set them in the repo-root .env file."
        )
    return ChatOpenAI(
        model=settings["MODEL"],
        base_url=settings["LLM_URL"],
        api_key=settings["LLM_API_KEY"],
        temperature=0,
        # Bounds the tokens one completion may produce (sent to the provider as
        # max_completion_tokens); override with LLM_MAX_OUTPUT_TOKENS.
        max_tokens=_max_output_tokens(),
        # The router forwards to OpenRouter, where "none" disables thinking.
        extra_body={"reasoning_effort": "none"},
    )


def next_ai_message(
    messages: Sequence[AnyMessage],
    model: BaseChatModel,
    tools: Sequence[BaseTool],
    *,
    force_finalize: bool = False,
) -> AIMessage:
    """Run one model turn, binding tools unless the run must finalize.

    Shared by the LangGraph agent and the Temporal decision Activity so both
    use the same system prompt, finalize rule and tool binding.
    """
    prompt = [SystemMessage(content=SYSTEM_PROMPT), *messages]
    if force_finalize or _should_finalize(messages):
        # No tools are bound here, so the model cannot keep searching.
        prompt.append(HumanMessage(content=FINALIZE_PROMPT))
        return model.invoke(prompt)
    return model.bind_tools(list(tools)).invoke(prompt)


def build_agent(
    model: BaseChatModel | None = None,
    tools: Sequence[BaseTool] | None = None,
) -> CompiledStateGraph:
    """Compile the agent graph: model -> tools -> model, until no tool calls."""
    tool_list = list(tools) if tools is not None else list(ALL_TOOLS)
    base_model = model or make_model()

    def call_model(state: AgentState) -> dict[str, list[AnyMessage]]:
        return {"messages": [next_ai_message(state["messages"], base_model, tool_list)]}

    graph = StateGraph(AgentState)
    graph.add_node("agent", call_model)
    graph.add_node("tools", ToolNode(tool_list))
    graph.add_edge(START, "agent")
    graph.add_conditional_edges("agent", tools_condition, {"tools": "tools", END: END})
    graph.add_edge("tools", "agent")
    return graph.compile()


__all__ = [
    "MAX_OUTPUT_TOKENS",
    "SYSTEM_PROMPT",
    "AgentState",
    "build_agent",
    "make_model",
    "next_ai_message",
]
