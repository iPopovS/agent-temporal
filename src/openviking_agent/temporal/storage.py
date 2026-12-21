"""Local, swappable storage for drafts, final reports and publications.

The Activities depend on the small protocols below, not on the concrete
implementations, so the local file/SQLite stores can later be replaced by
external services without touching the Workflow or the Activity contracts.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from .models import DraftRef, PublishResult, ReportRef

_SAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")
_REPO_ROOT = Path(__file__).resolve().parents[3]


def _safe_component(value: str) -> str:
    cleaned = _SAFE_RE.sub("_", value).strip("._") or "unnamed"
    return cleaned


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}.", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _write_json_atomic(path: Path, payload: dict) -> None:
    _write_text_atomic(path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


class ReportStore(Protocol):
    """Storage for approval drafts and final reports."""

    def save_draft(
        self, job_id: str, tenant_id: str, draft_id: str, content: str
    ) -> DraftRef: ...

    def save_final_report(
        self, job_id: str, tenant_id: str, content: str
    ) -> ReportRef: ...


class LocalReportStore:
    """File-based report storage under ``root/<tenant>/<job>/``."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def _job_dir(self, tenant_id: str, job_id: str) -> Path:
        return self.root / _safe_component(tenant_id) / _safe_component(job_id)

    def save_draft(
        self, job_id: str, tenant_id: str, draft_id: str, content: str
    ) -> DraftRef:
        path = (
            self._job_dir(tenant_id, job_id)
            / "drafts"
            / f"{_safe_component(draft_id)}.md"
        )
        _write_text_atomic(path, content)
        return DraftRef(draft_id=draft_id, uri=path.resolve().as_uri())

    def save_final_report(
        self, job_id: str, tenant_id: str, content: str
    ) -> ReportRef:
        path = self._job_dir(tenant_id, job_id) / "final.md"
        _write_text_atomic(path, content)
        return ReportRef(job_id=job_id, uri=path.resolve().as_uri())


class PublicationStore(Protocol):
    """Idempotent publication sink."""

    def publish(
        self, job_id: str, tenant_id: str, report_uri: str, idempotency_key: str
    ) -> PublishResult: ...


class SqlitePublicationStore:
    """Durable, idempotent publication store backed by SQLite.

    ``idempotency_key`` is the primary key, so a retried Activity (or a new
    Worker after a restart) returns the existing publication instead of
    creating a second one. Each publication also writes an observable JSON
    artifact under ``artifacts_dir``.
    """

    def __init__(self, db_path: Path, artifacts_dir: Path) -> None:
        self.db_path = Path(db_path)
        self.artifacts_dir = Path(artifacts_dir)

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
            # connection observes WAL.
            pass
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS publications (
                idempotency_key TEXT PRIMARY KEY,
                publication_id TEXT NOT NULL,
                job_id TEXT NOT NULL,
                tenant_id TEXT NOT NULL,
                report_uri TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        return conn

    def _artifact_path(self, publication_id: str) -> Path:
        return self.artifacts_dir / f"{_safe_component(publication_id)}.json"

    def publish(
        self, job_id: str, tenant_id: str, report_uri: str, idempotency_key: str
    ) -> PublishResult:
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT publication_id, idempotency_key, job_id, tenant_id, "
                    "report_uri, created_at FROM publications "
                    "WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if row is not None:
                    (
                        publication_id,
                        key,
                        stored_job_id,
                        stored_tenant_id,
                        uri,
                        created_at,
                    ) = row
                    artifact = self._artifact_path(publication_id)
                    if not artifact.is_file():
                        _write_json_atomic(
                            artifact,
                            {
                                "publication_id": publication_id,
                                "idempotency_key": key,
                                "job_id": stored_job_id,
                                "tenant_id": stored_tenant_id,
                                "report_uri": uri,
                                "created_at": created_at,
                            },
                        )
                    conn.execute("COMMIT")
                    return PublishResult(
                        publication_id=publication_id,
                        idempotency_key=key,
                        uri=artifact.resolve().as_uri(),
                        duplicate=True,
                    )

                publication_id = (
                    "pub-"
                    + hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:16]
                )
                created_at = datetime.now(UTC).isoformat()
                artifact = self._artifact_path(publication_id)
                _write_json_atomic(
                    artifact,
                    {
                        "publication_id": publication_id,
                        "idempotency_key": idempotency_key,
                        "job_id": job_id,
                        "tenant_id": tenant_id,
                        "report_uri": report_uri,
                        "created_at": created_at,
                    },
                )
                conn.execute(
                    "INSERT INTO publications "
                    "(idempotency_key, publication_id, job_id, tenant_id, "
                    "report_uri, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        idempotency_key,
                        publication_id,
                        job_id,
                        tenant_id,
                        report_uri,
                        created_at,
                    ),
                )
                conn.execute("COMMIT")
                return PublishResult(
                    publication_id=publication_id,
                    idempotency_key=idempotency_key,
                    uri=artifact.resolve().as_uri(),
                    duplicate=False,
                )
            except BaseException:
                conn.execute("ROLLBACK")
                raise


@dataclass(frozen=True)
class StoragePaths:
    """Resolved persistent paths for reports and publications."""

    reports_dir: Path
    publications_db: Path
    publications_dir: Path

    def as_dict(self) -> dict[str, str]:
        return {
            "reports_dir": str(self.reports_dir),
            "publications_db": str(self.publications_db),
            "publications_dir": str(self.publications_dir),
        }


def get_storage_paths() -> StoragePaths:
    """Return the configured report/publication paths.

    ``REPORTS_DIR``, ``PUBLICATIONS_DB`` and ``PUBLICATIONS_DIR`` must point to
    storage that survives Worker replacement and is shared by every Worker on
    the task queue (see README).
    """
    reports_override = os.getenv("REPORTS_DIR")
    root = (
        Path(reports_override).expanduser().resolve()
        if reports_override
        else (_REPO_ROOT / "reports").resolve()
    )
    db_override = os.getenv("PUBLICATIONS_DB")
    dir_override = os.getenv("PUBLICATIONS_DIR")
    db_path = (
        Path(db_override).expanduser().resolve()
        if db_override
        else root / "publications.db"
    )
    artifacts_dir = (
        Path(dir_override).expanduser().resolve()
        if dir_override
        else root / "publications"
    )
    return StoragePaths(
        reports_dir=root,
        publications_db=db_path,
        publications_dir=artifacts_dir,
    )


def prepare_storage_paths() -> StoragePaths:
    """Create/validate persistent storage directories at Worker startup."""
    paths = get_storage_paths()
    for directory in (
        paths.reports_dir,
        paths.publications_db.parent,
        paths.publications_dir,
    ):
        directory.mkdir(parents=True, exist_ok=True)
        if not directory.is_dir():
            raise NotADirectoryError(f"storage path is not a directory: {directory}")
    return paths


def get_report_store() -> ReportStore:
    """Return the configured report store (local files by default)."""
    return LocalReportStore(get_storage_paths().reports_dir)


def get_publication_store() -> PublicationStore:
    """Return the configured publication store (SQLite by default)."""
    paths = get_storage_paths()
    return SqlitePublicationStore(paths.publications_db, paths.publications_dir)


__all__ = [
    "LocalReportStore",
    "PublicationStore",
    "ReportStore",
    "SqlitePublicationStore",
    "StoragePaths",
    "get_publication_store",
    "get_report_store",
    "get_storage_paths",
    "prepare_storage_paths",
]
