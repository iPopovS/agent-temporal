"""Data models for the Temporal agent-job workflow.

All payloads are plain dataclasses so Temporal's default JSON data converter
can serialize them without a custom converter. LangChain messages are Pydantic
models, so the Workflow carries them as :class:`MessageRecord` values and the
decision Activity converts to/from LangChain messages.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

# Task queue shared by the worker, starter and tests.
TASK_QUEUE = "openviking-agent-jobs"

# Job lifecycle statuses.
STATUS_QUEUED = "QUEUED"
STATUS_RUNNING = "RUNNING"
STATUS_WAITING_EVENT = "WAITING_EVENT"
STATUS_SUCCEEDED = "SUCCEEDED"
STATUS_FAILED = "FAILED"
STATUS_CANCELLED = "CANCELLED"
STATUS_TIMED_OUT = "TIMED_OUT"

TERMINAL_STATUSES = frozenset(
    {STATUS_SUCCEEDED, STATUS_FAILED, STATUS_CANCELLED, STATUS_TIMED_OUT}
)

# Structured decisions returned by the decision Activity.
ACTION_CALL_TOOL = "CALL_TOOL"
ACTION_REQUEST_APPROVAL = "REQUEST_APPROVAL"
ACTION_COMPLETE = "COMPLETE"

DecisionAction = Literal["CALL_TOOL", "REQUEST_APPROVAL", "COMPLETE"]

# Approval event types and decisions.
EVENT_APPROVAL_RESPONSE = "APPROVAL_RESPONSE"
DECISION_APPROVED = "APPROVED"
DECISION_REJECTED = "REJECTED"

# Machine-readable job errors.
ERROR_DEADLINE_EXPIRED = "deadline_expired"
ERROR_STEP_LIMIT = "step_limit_exceeded"
ERROR_APPROVAL_REJECTED = "approval_rejected"


@dataclass
class JobInput:
    """Input for one agent job."""

    job_id: str
    tenant_id: str
    created_at: datetime
    deadline_at: datetime
    priority: int
    idempotency_key: str
    document_ids: list[str]
    question: str
    require_approval: bool = False
    max_steps: int = 16
    # Optional deterministic start-to-close timeout overrides for experiments
    # and tests. ``None`` keeps the production defaults in ``workflows.py``.
    decide_timeout_seconds: float | None = None
    tool_timeout_seconds: float | None = None
    storage_timeout_seconds: float | None = None


@dataclass
class MessageRecord:
    """Serializable form of a LangChain chat message."""

    role: str  # "human" | "ai" | "tool"
    content: str = ""
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    tool_call_id: str | None = None
    name: str | None = None


@dataclass
class Decision:
    """Structured next action returned by the decision Activity."""

    action: DecisionAction
    tool_name: str | None = None
    arguments: dict[str, Any] = field(default_factory=dict)
    tool_call_id: str | None = None
    draft_id: str | None = None
    report: str | None = None


@dataclass
class DecideInput:
    """Input for one decision turn."""

    job_id: str
    tenant_id: str
    question: str
    document_ids: list[str]
    messages: list[MessageRecord]
    step_number: int
    max_steps: int
    require_approval: bool
    approval_granted: bool
    pending_draft: str | None = None


@dataclass
class DecisionResult:
    """Decision plus the AI message to append to the conversation."""

    decision: Decision
    ai_message: MessageRecord | None = None


@dataclass
class ToolInput:
    """Input for one tool execution."""

    job_id: str
    tenant_id: str
    document_ids: list[str]
    step_number: int
    tool_name: str
    arguments: dict[str, Any] = field(default_factory=dict)


@dataclass
class ToolResult:
    """Text result of one tool execution."""

    tool_name: str
    content: str
    is_error: bool = False


@dataclass
class StepRecord:
    """Durable record of one completed tool step."""

    step_number: int
    tool_name: str
    arguments: dict[str, Any] = field(default_factory=dict)
    result_preview: str = ""
    is_error: bool = False


@dataclass
class DraftInput:
    """Input for saving an approval draft."""

    job_id: str
    tenant_id: str
    draft_id: str
    content: str


@dataclass
class DraftRef:
    """Reference to a saved draft."""

    draft_id: str
    uri: str


@dataclass
class ReportInput:
    """Input for saving the final report."""

    job_id: str
    tenant_id: str
    report: str
    step_number: int


@dataclass
class ReportRef:
    """Reference to a saved final report."""

    job_id: str
    uri: str


@dataclass
class PublishInput:
    """Input for publishing a report."""

    job_id: str
    tenant_id: str
    report_uri: str
    idempotency_key: str


@dataclass
class PublishResult:
    """Result of a publication request."""

    publication_id: str
    idempotency_key: str
    uri: str
    duplicate: bool = False


@dataclass
class ApprovalEvent:
    """External approval/rejection event."""

    event_id: str
    job_id: str
    event_type: str
    approval_id: str
    decision: str
    reason: str | None = None


@dataclass
class EventAck:
    """Application-level acknowledgement for an external event."""

    accepted: bool
    reason: str
    status: str


@dataclass
class JobState:
    """Durable Workflow state (reconstructed by replay)."""

    job_id: str
    tenant_id: str
    status: str
    step_number: int
    agent_state: list[MessageRecord]
    completed_steps: list[StepRecord]
    deadline_at: datetime
    approval_id: str | None = None
    approval_result: str | None = None
    draft_id: str | None = None
    draft_uri: str | None = None
    draft_text: str | None = None
    rejection_reason: str | None = None
    report: str | None = None
    report_uri: str | None = None
    publication: PublishResult | None = None
    error: str | None = None
    processed_event_ids: list[str] = field(default_factory=list)


@dataclass
class JobStateView:
    """Query snapshot of the job state (without the full message list)."""

    job_id: str
    tenant_id: str
    status: str
    step_number: int
    completed_steps: list[StepRecord]
    deadline_at: datetime
    approval_id: str | None = None
    approval_result: str | None = None
    draft_id: str | None = None
    draft_uri: str | None = None
    rejection_reason: str | None = None
    report_uri: str | None = None
    publication: PublishResult | None = None
    error: str | None = None


@dataclass
class JobResult:
    """Terminal result returned by the Workflow."""

    job_id: str
    status: str
    steps_completed: int
    report: str | None = None
    report_uri: str | None = None
    publication: PublishResult | None = None
    error: str | None = None
    draft_id: str | None = None
    draft_uri: str | None = None
    rejection_reason: str | None = None


__all__ = [
    "ACTION_CALL_TOOL",
    "ACTION_COMPLETE",
    "ACTION_REQUEST_APPROVAL",
    "DECISION_APPROVED",
    "DECISION_REJECTED",
    "ERROR_APPROVAL_REJECTED",
    "ERROR_DEADLINE_EXPIRED",
    "ERROR_STEP_LIMIT",
    "EVENT_APPROVAL_RESPONSE",
    "STATUS_CANCELLED",
    "STATUS_FAILED",
    "STATUS_QUEUED",
    "STATUS_RUNNING",
    "STATUS_SUCCEEDED",
    "STATUS_TIMED_OUT",
    "STATUS_WAITING_EVENT",
    "TASK_QUEUE",
    "TERMINAL_STATUSES",
    "ApprovalEvent",
    "DecideInput",
    "Decision",
    "DecisionAction",
    "DecisionResult",
    "DraftInput",
    "DraftRef",
    "EventAck",
    "JobInput",
    "JobResult",
    "JobState",
    "JobStateView",
    "MessageRecord",
    "PublishInput",
    "PublishResult",
    "ReportInput",
    "ReportRef",
    "StepRecord",
    "ToolInput",
    "ToolResult",
]
