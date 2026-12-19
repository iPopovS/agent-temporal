"""Temporal integration for the OpenViking agent.

:mod:`openviking_agent.temporal.workflows` defines ``AgentJobWorkflow``,
:mod:`openviking_agent.temporal.activities` defines the Activities it calls,
and :mod:`openviking_agent.temporal.worker` / ``starter`` run them.
"""

from __future__ import annotations

__all__ = ["TASK_QUEUE", "JobInput", "JobResult"]


def __getattr__(name: str):
    # Lazy so importing the package does not load ``models`` before the
    # Workflow module's pass-through import block runs in the sandbox.
    if name in __all__:
        from . import models

        return getattr(models, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
