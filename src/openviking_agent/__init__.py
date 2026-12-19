"""Agent toolkit for OpenViking-backed agentic RAG.

:mod:`openviking_agent.agent` builds the LangGraph agent,
:mod:`openviking_agent.cli` is the console entry point, and the tools live in
:mod:`openviking_agent.keyword_search` (BM25) and
:mod:`openviking_agent.viking_tools` (grep, read, summaries).
"""

from __future__ import annotations

__all__ = ["main"]


def main() -> int:
    """Console entry point (``openviking-agent``): run the agent CLI."""
    from .cli import main as cli_main

    return cli_main()
