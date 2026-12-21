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

# Allowed state transitions (from -> set of allowed target statuses). Terminal
# statuses are intentionally absent: they have no outgoing transitions and are
# immutable once reached.
ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    STATUS_QUEUED: frozenset({STATUS_RUNNING, STATUS_CANCELLED, STATUS_TIMED_OUT}),
    STATUS_RUNNING: frozenset(
        {
            STATUS_RUNNING,
            STATUS_WAITING_EVENT,
            STATUS_SUCCEEDED,
            STATUS_FAILED,
            STATUS_CANCELLED,
            STATUS_TIMED_OUT,
        }
    ),
    STATUS_WAITING_EVENT: frozenset(
        {
            STATUS_RUNNING,
            STATUS_FAILED,
            STATUS_CANCELLED,
            STATUS_TIMED_OUT,
        }
    ),
}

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
ERROR_CANCELLED = "cancelled"

# ApplicationError type names raised by Activities. ``non_retryable=True`` on
# the error and the retry policies' ``non_retryable_error_types`` both refer to
# these names: permanent failures never retry, transient failures do.
ACTIVITY_ERROR_CONFIGURATION = "ConfigurationError"
ACTIVITY_ERROR_INVALID_INPUT = "InvalidInput"
ACTIVITY_ERROR_LLM = "LLMError"
ACTIVITY_ERROR_PERMISSION_DENIED = "PermissionDenied"
ACTIVITY_ERROR_STORAGE = "StorageError"
ACTIVITY_ERROR_TOOL = "ToolError"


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
    """Decision plus the AI message to append to the conversation.

    ``usage`` carries only token counts the provider reported; it stays
    ``None`` when the provider omits usage instead of inventing numbers.
    """

    decision: Decision
    ai_message: MessageRecord | None = None
    usage: dict[str, int] | None = None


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
    """Durable result of one completed logical step.

    The Workflow appends this record to ``JobState.completed_steps`` before it
    launches the next logical step. ``result_preview``/``result_chars`` plus
    ``result_ref`` (a draft/report URI for storage steps) summarise the result
    without duplicating a document body; the resumable conversation record
    lives in ``JobState.agent_state``.
    """

    step_number: int
    tool_name: str = ""
    arguments: dict[str, Any] = field(default_factory=dict)
    result_preview: str = ""
    is_error: bool = False
    action: str = ACTION_CALL_TOOL
    result_chars: int = 0
    result_ref: str | None = None


@dataclass
class DraftInput:
    """Input for saving an approval draft."""

    job_id: str
    tenant_id: str
    draft_id: str
    content: str
    step_number: int = 0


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
    """Input for publishing a report.

    ``idempotency_key`` is fixed by the Workflow for the logical publication
    and is identical for every retry attempt of that publication.
    """

    job_id: str
    tenant_id: str
    report_uri: str
    idempotency_key: str
    step_number: int = 0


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
    cancel_reason: str | None = None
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
    cancel_reason: str | None = None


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
    "ACTIVITY_ERROR_CONFIGURATION",
    "ACTIVITY_ERROR_INVALID_INPUT",
    "ACTIVITY_ERROR_LLM",
    "ACTIVITY_ERROR_PERMISSION_DENIED",
    "ACTIVITY_ERROR_STORAGE",
    "ACTIVITY_ERROR_TOOL",
    "ALLOWED_TRANSITIONS",
    "DECISION_APPROVED",
    "DECISION_REJECTED",
    "ERROR_APPROVAL_REJECTED",
    "ERROR_CANCELLED",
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
