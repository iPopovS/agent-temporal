"""Command-line entry point: one question per run, with a local text trace.

    uv run openviking-agent "Who is the individual associated with ...?"

The answer is printed to stdout; the trace (request, tool calls with their
arguments, tool results, final answer) is written to ``traces/`` and echoed to
stderr.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from .agent import build_agent
from .tracing import Trace, open_trace
from .viking_tools import ALL_TOOLS, close_client

RECURSION_LIMIT = 40
PREVIEW_CHARS = 1200


def _text(content: Any) -> str:
    """Flatten message content (a string or content blocks) to plain text."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and isinstance(block.get("text"), str):
                parts.append(block["text"])
        return "\n".join(parts)
    return "" if content is None else str(content)


def _preview(text: str, limit: int = PREVIEW_CHARS) -> str:
    """Trim a tool result for the trace, keeping the head."""
    text = text.strip()
    if len(text) <= limit:
        return text
    return f"{text[:limit]}\n... ({len(text) - limit} more characters)"


def _configure_stdio() -> None:
    """Write UTF-8 to the console so article text is not mangled on Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")


def run(question: str, trace: Trace) -> tuple[str, int]:
    """Run one question through the agent, tracing every step.

    Returns the final answer and the number of tool calls made.
    """
    agent = build_agent()
    trace.section("request", question)

    answer = ""
    step = 0
    calls = 0
    for update in agent.stream(
        {"messages": [HumanMessage(content=question)]},
        config={"recursion_limit": RECURSION_LIMIT},
        stream_mode="updates",
    ):
        for payload in update.values():
            for message in payload.get("messages") or []:
                if isinstance(message, AIMessage):
                    step += 1
                    text = _text(message.content).strip()
                    if text:
                        trace.section(f"step {step} | agent", _preview(text))
                    for call in message.tool_calls:
                        calls += 1
                        trace.section(
                            f"step {step} | call {call['name']}",
                            json.dumps(call["args"], ensure_ascii=False, indent=2),
                        )
                    if not message.tool_calls:
                        answer = text
                elif isinstance(message, ToolMessage):
                    trace.section(
                        f"step {step} | result {message.name}",
                        _preview(_text(message.content)),
                    )
    return answer, calls


def main(argv: list[str] | None = None) -> int:
    """Parse the command line, run the agent and print the answer."""
    parser = argparse.ArgumentParser(
        prog="openviking-agent",
        description="Agentic RAG over the OpenViking document corpus.",
    )
    parser.add_argument("question", nargs="+", help="Question to answer.")
    parser.add_argument(
        "--trace-dir",
        default="traces",
        help="Directory for the run trace (default: traces).",
    )
    args = parser.parse_args(argv)
    question = " ".join(args.question).strip()
    if not question:
        parser.error("the question must not be empty")

    _configure_stdio()
    started = time.monotonic()
    try:
        with open_trace(Path(args.trace_dir), stream=sys.stderr) as trace:
            trace.write("openviking-agent run")
            trace.write(f"started: {datetime.now().isoformat(timespec='seconds')}")
            trace.write(f"model: {os.getenv('MODEL', '<unset>')}")
            trace.write(f"tools: {', '.join(tool.name for tool in ALL_TOOLS)}")
            trace.write(f"trace: {trace.path}")
            answer, calls = run(question, trace)
            # The answer is printed to stdout below, so keep it out of the echo.
            trace.section("answer", answer or "<no answer>", echo=False)
            trace.write(
                f"\nfinished: {datetime.now().isoformat(timespec='seconds')} "
                f"({time.monotonic() - started:.1f}s, {calls} tool calls)"
            )
    except KeyboardInterrupt:
        print("Interrupted.", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001 - the CLI reports instead of dumping
        print(f"Error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        close_client()

    print(answer)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
