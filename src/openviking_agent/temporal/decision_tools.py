"""Extra tool bound only by the Temporal decision Activity.

The existing CLI agent's toolset (``viking_tools.ALL_TOOLS``) is unchanged.
The decision Activity adds ``request_approval`` so the model can explicitly ask
for human approval; the Activity intercepts that call and turns it into a
``REQUEST_APPROVAL`` decision instead of executing it as a tool.
"""

from __future__ import annotations

from typing import Annotated

from langchain_core.tools import tool
from pydantic import Field

REQUEST_APPROVAL_TOOL_NAME = "request_approval"


@tool
def request_approval(
    draft: Annotated[
        str,
        Field(description="The draft report to send for human approval."),
    ],
) -> str:
    """Request human approval for a draft report before it is published.

    Call this when you have a complete draft and want a human to approve it
    before publication. The draft is saved and the job waits for an approval
    decision.
    """
    return "Approval requested."


__all__ = ["REQUEST_APPROVAL_TOOL_NAME", "request_approval"]
