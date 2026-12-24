"""Data models for the Temporal agent-job workflow.

All payloads are plain dataclasses so Temporal's default JSON data converter
can serialize them without a custom converter. LangChain messages are Pydantic
models, so the Workflow carries them as :class:`MessageRecord` values and the
decision Activity converts to/from LangChain messages.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

# Task queue shared by the worker, starter and tests.
TASK_QUEUE = "openviking-agent-jobs"

# Scheduler identity and defaults (Part 3).
SCHEDULER_WORKFLOW_ID = "agent-scheduler"
TOTAL_LIMIT = 8
PER_USER_LIMIT = 2
QUEUE_LIMIT = 32
SCHEDULER_TICK_SECONDS = 1.0
SCHEDULER_CONTINUE_AS_NEW_HISTORY_LENGTH = 2000
SCHEDULER_CONTINUE_AS_NEW_HISTORY_SIZE = 1_000_000
# Longest logical step path (DECIDE 5min + STORAGE 2min + PUBLISH 2min). The
# lease is recorded for observability only; permits are never auto-released.
MAX_STEP_DURATION_SECONDS = 540.0

# Scheduler policy values. Stage 2 stores the policy and uses a simple
# FIFO-eligible grant order; Stage 3 implements the fair/FIFO policies.
POLICY_FAIR = "fair"
POLICY_FIFO = "fifo"
SCHEDULER_POLICIES = frozenset({POLICY_FAIR, POLICY_FIFO})

# Permit ack states.
PERMIT_STATE_GRANTED = "GRANTED"
PERMIT_STATE_QUEUED = "QUEUED"
PERMIT_STATE_REJECTED = "REJECTED"

# Job-level admission state (separate from ``status``).
ADMISSION_NONE = "NONE"
ADMISSION_QUEUED = "QUEUED"
ADMISSION_GRANTED = "GRANTED"
ADMISSION_REJECTED = "REJECTED"

# Machine-readable admission errors.
ERROR_ADMISSION_REJECTED = "admission_rejected"
ERROR_QUEUE_FULL = "queue_full"
ERROR_SCHEDULER_UNAVAILABLE = "scheduler_unavailable"

REASON_QUEUE_FULL = "queue_full"


def scheduler_workflow_id(task_queue: str) -> str:
    """Deterministic scheduler Workflow ID for one execution resource pool.

    The production ``TASK_QUEUE`` uses the stable ``SCHEDULER_WORKFLOW_ID``;
    any other task queue (for example a per-test queue) gets a deterministic
    suffix so separate pools never share one scheduler.
    """
    if task_queue == TASK_QUEUE:
        return SCHEDULER_WORKFLOW_ID
    digest = hashlib.sha256(task_queue.encode("utf-8")).hexdigest()[:12]
    return f"{SCHEDULER_WORKFLOW_ID}-{digest}"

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
    """Input for one agent job.

    ``priority`` is carried into the permit request, the scheduler logs and
    ``ActivePermit`` for observability, but it is **not interpreted** by the
    scheduler: all jobs are equal priority under the fair policy (round-robin
    across tenants, FIFO within a tenant), so no aging/starvation protection
    for priorities is needed. See ``docs/part3-design.md`` §4.
    """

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
    # Optional scheduler Workflow ID override. When unset the job resolves the
    # scheduler deterministically from its task queue.
    scheduler_id: str | None = None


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
    admission_state: str = ADMISSION_NONE
    permit_id: str | None = None
    queue_position: int | None = None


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
    admission_state: str = ADMISSION_NONE
    permit_id: str | None = None
    queue_position: int | None = None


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
    admission_state: str = ADMISSION_NONE
    permit_id: str | None = None
    queue_position: int | None = None


@dataclass
class PermitRequest:
    """Job -> scheduler: request the permit for one logical step."""

    permit_id: str
    job_id: str
    tenant_id: str
    step_number: int
    priority: int = 0


@dataclass
class PermitAck:
    """Scheduler -> job: outcome for one permit request."""

    permit_id: str
    job_id: str
    tenant_id: str
    step_number: int
    state: str
    queue_position: int | None = None
    enqueue_sequence: int | None = None
    reason: str = ""
    active_total: int = 0
    active_by_user: dict[str, int] = field(default_factory=dict)
    granted_at: datetime | None = None
    wait_seconds: float | None = None


@dataclass
class PermitRelease:
    """Job -> scheduler: release a permit (active or still queued)."""

    permit_id: str
    job_id: str
    tenant_id: str
    step_number: int
    reason: str = "step_completed"


@dataclass
class JobFinished:
    """Job -> scheduler: the job reached a terminal state."""

    job_id: str
    tenant_id: str
    status: str
    error: str | None = None
    steps_completed: int = 0


@dataclass
class ForceReleasePermit:
    """Operator -> scheduler: exceptional recovery release with attestation."""

    permit_id: str
    job_id: str
    tenant_id: str
    step_number: int
    operator: str
    evidence: dict[str, Any] = field(default_factory=dict)
    attested_stopped: bool = False


@dataclass
class ActivePermit:
    """One granted permit (a logical step holding an execution slot)."""

    permit_id: str
    job_id: str
    tenant_id: str
    step_number: int
    enqueue_sequence: int
    granted_at: datetime
    lease_expires_at: datetime
    priority: int = 0
    enqueued_at: datetime | None = None


@dataclass
class JobSchedulerState:
    """Per-job scheduler record: high-water mark, last ack and lifecycle."""

    tenant_id: str
    high_water_step: int = -1
    status: str = "ACTIVE"
    last_ack: PermitAck | None = None
    finished: bool = False
    active_permit_id: str | None = None


@dataclass
class SchedulerConfig:
    """Immutable scheduler configuration (carried across Continue-As-New)."""

    total_limit: int = TOTAL_LIMIT
    per_user_limit: int = PER_USER_LIMIT
    queue_limit: int = QUEUE_LIMIT
    policy: str = POLICY_FAIR
    tick_seconds: float = SCHEDULER_TICK_SECONDS
    continue_as_new_history_length: int = SCHEDULER_CONTINUE_AS_NEW_HISTORY_LENGTH
    continue_as_new_history_size: int = SCHEDULER_CONTINUE_AS_NEW_HISTORY_SIZE
    max_step_duration_seconds: float = MAX_STEP_DURATION_SECONDS

    def validate(self) -> None:
        if self.total_limit < 1:
            raise ValueError("total_limit must be >= 1")
        if self.per_user_limit < 1:
            raise ValueError("per_user_limit must be >= 1")
        if self.queue_limit < 0:
            raise ValueError("queue_limit must be >= 0")
        if self.policy not in SCHEDULER_POLICIES:
            raise ValueError(f"unknown scheduler policy: {self.policy!r}")
        if self.tick_seconds <= 0:
            raise ValueError("tick_seconds must be > 0")
        if self.continue_as_new_history_length < 1:
            raise ValueError("continue_as_new_history_length must be >= 1")
        if self.continue_as_new_history_size < 1:
            raise ValueError("continue_as_new_history_size must be >= 1")
        if self.max_step_duration_seconds <= 0:
            raise ValueError("max_step_duration_seconds must be > 0")



@dataclass
class SchedulerCounters:
    """Durable counters for observability and metrics."""

    requests_total: int = 0
    grants_total: int = 0
    queued_total: int = 0
    rejected_total: int = 0
    released_total: int = 0
    duplicate_requests_total: int = 0
    duplicate_releases_total: int = 0
    grants_by_user: dict[str, int] = field(default_factory=dict)
    completions_by_user: dict[str, int] = field(default_factory=dict)
    rejections_by_user: dict[str, int] = field(default_factory=dict)
    rejected_at_step_0: int = 0
    rejected_later: int = 0
    permit_held_seconds_by_user: dict[str, float] = field(default_factory=dict)
    wait_seconds_by_user: dict[str, float] = field(default_factory=dict)
    max_permit_held_seconds: float = 0.0
    max_wait_seconds: float = 0.0
    max_wait_seconds_by_user: dict[str, float] = field(default_factory=dict)
    max_queue_length: int = 0
    max_active_total: int = 0
    max_active_by_user: dict[str, int] = field(default_factory=dict)
    max_observed_queue_age_seconds: float = 0.0
    completed_jobs_total: int = 0
    finished_by_status: dict[str, int] = field(default_factory=dict)
    force_releases_total: int = 0
    force_release_rejections_total: int = 0
    unresolved_terminated_jobs: int = 0


@dataclass
class PolicyState:
    """Scheduler policy state carried across Continue-As-New.

    ``rr_ring`` lists the tenants with queued requests in first-enqueue order
    and ``rr_pointer`` is the index of the next tenant to consider for the
    fair (round-robin) policy. Both are part of the ``SchedulerState``
    snapshot, so the round-robin position survives Continue-As-New and replay.
    """

    rr_ring: list[str] = field(default_factory=list)
    rr_pointer: int = 0


@dataclass
class SchedulerState:
    """Complete durable scheduler snapshot (Continue-As-New argument)."""

    config: SchedulerConfig = field(default_factory=SchedulerConfig)
    active_permits: dict[str, ActivePermit] = field(default_factory=dict)
    queued: list[PermitRequest] = field(default_factory=list)
    next_enqueue_sequence: int = 0
    job_high_water: dict[str, int] = field(default_factory=dict)
    job_state: dict[str, JobSchedulerState] = field(default_factory=dict)
    counters: SchedulerCounters = field(default_factory=SchedulerCounters)
    policy_state: PolicyState = field(default_factory=PolicyState)
    job_to_permit: dict[str, str] = field(default_factory=dict)
    permit_to_job: dict[str, str] = field(default_factory=dict)
    enqueued_at: dict[str, datetime] = field(default_factory=dict)
    enqueue_sequences: dict[str, int] = field(default_factory=dict)


@dataclass
class SchedulerStateView:
    """Read-only snapshot returned by the ``get_scheduler_state`` query."""

    config: SchedulerConfig
    active_total: int
    active_by_user: dict[str, int]
    queue_length: int
    queued: list[PermitRequest]
    active_permits: list[ActivePermit]
    counters: SchedulerCounters
    policy_state: PolicyState
    job_high_water: dict[str, int]
    job_to_permit: dict[str, str]
    next_enqueue_sequence: int = 0
    oldest_queued_age_seconds: float | None = None
    stale_permits: list[str] = field(default_factory=list)
    rejected_total: int = 0
    rejected_by_user: dict[str, int] = field(default_factory=dict)

    @property
    def active_steps(self) -> int:
        """Granted/active permits: the scheduler's "active steps".

        This is ``active_total``. It is not a count of physically executing
        Activities; the experiment measures executing Activities separately
        from the harness (normally ``executing_activities <= active_steps``).
        """
        return self.active_total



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
    "ADMISSION_GRANTED",
    "ADMISSION_NONE",
    "ADMISSION_QUEUED",
    "ADMISSION_REJECTED",
    "ALLOWED_TRANSITIONS",
    "DECISION_APPROVED",
    "DECISION_REJECTED",
    "ERROR_ADMISSION_REJECTED",
    "ERROR_APPROVAL_REJECTED",
    "ERROR_CANCELLED",
    "ERROR_DEADLINE_EXPIRED",
    "ERROR_QUEUE_FULL",
    "ERROR_SCHEDULER_UNAVAILABLE",
    "ERROR_STEP_LIMIT",
    "EVENT_APPROVAL_RESPONSE",
    "MAX_STEP_DURATION_SECONDS",
    "PERMIT_STATE_GRANTED",
    "PERMIT_STATE_QUEUED",
    "PERMIT_STATE_REJECTED",
    "PER_USER_LIMIT",
    "POLICY_FAIR",
    "POLICY_FIFO",
    "QUEUE_LIMIT",
    "REASON_QUEUE_FULL",
    "SCHEDULER_CONTINUE_AS_NEW_HISTORY_LENGTH",
    "SCHEDULER_CONTINUE_AS_NEW_HISTORY_SIZE",
    "SCHEDULER_POLICIES",
    "SCHEDULER_TICK_SECONDS",
    "SCHEDULER_WORKFLOW_ID",
    "STATUS_CANCELLED",
    "STATUS_FAILED",
    "STATUS_QUEUED",
    "STATUS_RUNNING",
    "STATUS_SUCCEEDED",
    "STATUS_TIMED_OUT",
    "STATUS_WAITING_EVENT",
    "TASK_QUEUE",
    "TERMINAL_STATUSES",
    "TOTAL_LIMIT",
    "ActivePermit",
    "ApprovalEvent",
    "DecideInput",
    "Decision",
    "DecisionAction",
    "DecisionResult",
    "DraftInput",
    "DraftRef",
    "EventAck",
    "ForceReleasePermit",
    "JobFinished",
    "JobInput",
    "JobResult",
    "JobSchedulerState",
    "JobState",
    "JobStateView",
    "MessageRecord",
    "PermitAck",
    "PermitRelease",
    "PermitRequest",
    "PolicyState",
    "PublishInput",
    "PublishResult",
    "ReportInput",
    "ReportRef",
    "SchedulerConfig",
    "SchedulerCounters",
    "SchedulerState",
    "SchedulerStateView",
    "StepRecord",
    "ToolInput",
    "ToolResult",
    "scheduler_workflow_id",
]
