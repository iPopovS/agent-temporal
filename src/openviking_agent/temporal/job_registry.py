"""Durable, idempotent job registry backed by SQLite.

The registry is the source of truth for logical job creation. A job is keyed
by ``(tenant_id, idempotency_key)`` so a repeated creation request returns the
original job instead of creating a second one. The registered ``job_id`` is
also used as the Temporal Workflow ID.

Registry statuses are separate from the Workflow's job statuses:

* ``REGISTERED`` - the job row exists but the Workflow start has not been
  confirmed yet. A retry attempts to start the Workflow.
* ``STARTED`` - the Workflow start was confirmed (or Temporal reported it was
  already started). A retry returns the existing job without calling
  ``start_workflow`` again, which keeps job creation idempotent even after the
  Workflow has completed and left the Namespace retention window.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from .models import TASK_QUEUE, JobInput
from .workflows import AgentJobWorkflow

JOB_STATUS_REGISTERED = "REGISTERED"
JOB_STATUS_STARTED = "STARTED"

_REPO_ROOT = Path(__file__).resolve().parents[3]


class IdempotencyConflictError(ValueError):
    """Raised when an idempotency key is reused with a different request payload."""

    def __init__(
        self,
        tenant_id: str,
        idempotency_key: str,
        job_id: str,
        fields: tuple[str, ...],
    ) -> None:
        self.tenant_id = tenant_id
        self.idempotency_key = idempotency_key
        self.job_id = job_id
        self.fields = fields
        super().__init__(
            f"idempotency key {idempotency_key!r} for tenant {tenant_id!r} "
            f"was already used by job {job_id!r} with a different request "
            f"payload (differing fields: {', '.join(fields)})"
        )


@dataclass
class JobRegistration:
    """Result of registering a job in the registry."""

    job: JobInput
    status: str
    duplicate: bool = False


class JobRegistry(Protocol):
    """Durable, idempotent job registry."""

    def register(self, job: JobInput) -> JobRegistration: ...

    def mark_started(self, job_id: str) -> None: ...

    def get(self, tenant_id: str, idempotency_key: str) -> JobInput | None: ...

    def get_by_job_id(self, job_id: str) -> JobInput | None: ...

    def get_status(self, job_id: str) -> str | None: ...


def _payload_conflicts(existing: JobInput, incoming: JobInput) -> tuple[str, ...]:
    """Return the request fields that differ between two jobs.

    The logical request payload is ``question``, ``document_ids`` (order is
    insignificant), ``require_approval``, ``max_steps`` and ``priority``.
    ``job_id``, ``created_at`` and ``deadline_at`` are excluded because a
    retry naturally carries new metadata while the original job is preserved.
    """
    conflicts: list[str] = []
    if existing.question != incoming.question:
        conflicts.append("question")
    if sorted(existing.document_ids) != sorted(incoming.document_ids):
        conflicts.append("document_ids")
    if existing.require_approval != incoming.require_approval:
        conflicts.append("require_approval")
    if existing.max_steps != incoming.max_steps:
        conflicts.append("max_steps")
    if existing.priority != incoming.priority:
        conflicts.append("priority")
    return tuple(conflicts)


def _rollback(conn: sqlite3.Connection) -> None:
    try:
        conn.execute("ROLLBACK")
    except sqlite3.OperationalError:
        pass


class SqliteJobRegistry:
    """SQLite-backed job registry with a unique ``(tenant_id, idempotency_key)``."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        conn.execute("PRAGMA busy_timeout=30000")
        try:
            conn.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError:
            # WAL is persistent in the database file. Concurrent first-time
            # connections can race while switching the journal mode; the
            # connection still works in the current mode and a later
            # connection will observe WAL.
            pass
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                tenant_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                job_id TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                deadline_at TEXT NOT NULL,
                priority INTEGER NOT NULL,
                document_ids TEXT NOT NULL,
                question TEXT NOT NULL,
                require_approval INTEGER NOT NULL,
                max_steps INTEGER NOT NULL,
                workflow_started_at TEXT,
                PRIMARY KEY (tenant_id, idempotency_key)
            )
            """
        )
        return conn

    @staticmethod
    def _row_to_stored(row: tuple) -> tuple[JobInput, str]:
        (
            job_id,
            tenant_id,
            idempotency_key,
            status,
            created_at,
            deadline_at,
            priority,
            document_ids,
            question,
            require_approval,
            max_steps,
        ) = row
        job = JobInput(
            job_id=job_id,
            tenant_id=tenant_id,
            created_at=datetime.fromisoformat(created_at),
            deadline_at=datetime.fromisoformat(deadline_at),
            priority=priority,
            idempotency_key=idempotency_key,
            document_ids=json.loads(document_ids),
            question=question,
            require_approval=bool(require_approval),
            max_steps=max_steps,
        )
        return job, status

    def _select(
        self, conn: sqlite3.Connection, tenant_id: str, idempotency_key: str
    ) -> tuple[JobInput, str] | None:
        row = conn.execute(
            "SELECT job_id, tenant_id, idempotency_key, status, created_at, "
            "deadline_at, priority, document_ids, question, require_approval, "
            "max_steps FROM jobs WHERE tenant_id = ? AND idempotency_key = ?",
            (tenant_id, idempotency_key),
        ).fetchone()
        return self._row_to_stored(row) if row is not None else None

    @staticmethod
    def _existing_registration(
        stored: tuple[JobInput, str], incoming: JobInput
    ) -> JobRegistration:
        existing, status = stored
        conflicts = _payload_conflicts(existing, incoming)
        if conflicts:
            raise IdempotencyConflictError(
                incoming.tenant_id,
                incoming.idempotency_key,
                existing.job_id,
                conflicts,
            )
        return JobRegistration(job=existing, status=status, duplicate=True)

    def register(self, job: JobInput) -> JobRegistration:
        """Register ``job`` or return the existing job for the same key.

        A repeated request with the same ``(tenant_id, idempotency_key)`` and
        the same logical request payload returns the original job. A different
        payload raises :class:`IdempotencyConflictError`.
        """
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                stored = self._select(conn, job.tenant_id, job.idempotency_key)
                if stored is not None:
                    conn.execute("COMMIT")
                    return self._existing_registration(stored, job)
                conn.execute(
                    "INSERT INTO jobs (tenant_id, idempotency_key, job_id, status, "
                    "created_at, deadline_at, priority, document_ids, question, "
                    "require_approval, max_steps) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        job.tenant_id,
                        job.idempotency_key,
                        job.job_id,
                        JOB_STATUS_REGISTERED,
                        job.created_at.isoformat(),
                        job.deadline_at.isoformat(),
                        job.priority,
                        json.dumps(list(job.document_ids)),
                        job.question,
                        int(job.require_approval),
                        job.max_steps,
                    ),
                )
                conn.execute("COMMIT")
                return JobRegistration(
                    job=job, status=JOB_STATUS_REGISTERED, duplicate=False
                )
            except sqlite3.IntegrityError:
                _rollback(conn)
                stored = self._select(conn, job.tenant_id, job.idempotency_key)
                if stored is not None:
                    return self._existing_registration(stored, job)
                raise
            except BaseException:
                _rollback(conn)
                raise

    def mark_started(self, job_id: str) -> None:
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "UPDATE jobs SET status = ?, "
                    "workflow_started_at = COALESCE(workflow_started_at, ?) "
                    "WHERE job_id = ?",
                    (JOB_STATUS_STARTED, datetime.now(UTC).isoformat(), job_id),
                )
                conn.execute("COMMIT")
            except BaseException:
                _rollback(conn)
                raise

    def get(self, tenant_id: str, idempotency_key: str) -> JobInput | None:
        with closing(self._connect()) as conn:
            stored = self._select(conn, tenant_id, idempotency_key)
            return stored[0] if stored is not None else None

    def get_by_job_id(self, job_id: str) -> JobInput | None:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT job_id, tenant_id, idempotency_key, status, created_at, "
                "deadline_at, priority, document_ids, question, require_approval, "
                "max_steps FROM jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            return self._row_to_stored(row)[0] if row is not None else None

    def get_status(self, job_id: str) -> str | None:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT status FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            return row[0] if row is not None else None


def _jobs_db_path() -> Path:
    override = os.getenv("JOBS_DB")
    if override:
        return Path(override).expanduser()
    reports_override = os.getenv("REPORTS_DIR")
    root = (
        Path(reports_override).expanduser()
        if reports_override
        else _REPO_ROOT / "reports"
    )
    return root / "jobs.db"


def get_job_registry() -> JobRegistry:
    """Return the configured job registry (SQLite by default)."""
    return SqliteJobRegistry(_jobs_db_path())


async def create_job(
    client: Client,
    job: JobInput,
    *,
    registry: JobRegistry | None = None,
    task_queue: str = TASK_QUEUE,
) -> JobInput:
    """Register ``job`` idempotently and ensure its Workflow is started.

    The registry status is the primary idempotency guarantee: a job already
    marked ``STARTED`` is returned without calling ``start_workflow`` again,
    even if the original Workflow has completed. A job still ``REGISTERED``
    (for example after a failed start or a crash before ``mark_started``)
    attempts the start; ``WorkflowAlreadyStartedError`` is treated as already
    started.
    """
    if registry is None:
        registry = get_job_registry()
    registration = registry.register(job)
    registered = registration.job
    if registration.status == JOB_STATUS_STARTED:
        return registered
    try:
        await client.start_workflow(
            AgentJobWorkflow.run,
            registered,
            id=registered.job_id,
            task_queue=task_queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        pass
    registry.mark_started(registered.job_id)
    return registered


__all__ = [
    "JOB_STATUS_REGISTERED",
    "JOB_STATUS_STARTED",
    "IdempotencyConflictError",
    "JobRegistration",
    "JobRegistry",
    "SqliteJobRegistry",
    "create_job",
    "get_job_registry",
]
