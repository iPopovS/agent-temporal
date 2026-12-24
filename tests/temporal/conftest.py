"""Shared fixtures for the Temporal failure/recovery tests.

Every test isolates ``REPORTS_DIR``, ``PUBLICATIONS_DB`` and
``PUBLICATIONS_DIR`` under ``tmp_path`` and uses an ephemeral
``WorkflowEnvironment`` test server that the fixture starts and shuts down.
Nothing touches the repository's ``reports/`` or ``data/`` directories and no
real LLM, API key or OpenViking corpus is required.
"""

from __future__ import annotations

import shutil
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from temporalio.testing import WorkflowEnvironment

_TEMPORAL_TESTS_DIR = Path(__file__).resolve().parent
if str(_TEMPORAL_TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(_TEMPORAL_TESTS_DIR))


@pytest.fixture
def storage_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate report/publication storage under ``tmp_path``."""
    root = tmp_path / "reports"
    monkeypatch.setenv("REPORTS_DIR", str(root))
    monkeypatch.setenv("PUBLICATIONS_DB", str(root / "publications.db"))
    monkeypatch.setenv("PUBLICATIONS_DIR", str(root / "publications"))
    return root


@pytest_asyncio.fixture
async def temporal_env() -> AsyncIterator[WorkflowEnvironment]:
    """Ephemeral Temporal dev server managed by the SDK test environment.

    A full-featured local server is used (not the legacy V1 Java test
    server) because these tests assert Temporal history evidence: retry
    attempt numbers, ``ActivityTaskStarted.last_failure`` (including the
    Start-To-Close timeout), and retry-state on terminal failure. Retry
    backoff and the one Start-To-Close timeout are real time. The server is
    stopped when the test finishes and is not a permanent deployment.
    """
    existing_cli = shutil.which("temporal")
    env = await WorkflowEnvironment.start_local(
        dev_server_existing_path=existing_cli,
        dev_server_log_level="error",
    )
    try:
        yield env
    finally:
        await env.shutdown()
