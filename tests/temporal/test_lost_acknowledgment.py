"""Scenario 3: a publication side effect commits but its Activity ack is lost.

The test publication Activity runs the real ``publish_report`` Activity code
against the isolated SQLite sink under ``tmp_path`` and then fails before
returning the Activity result. Temporal retries with the identical
``PublishInput`` (same idempotency key); the retry finds the existing row.

Assertions: one publication row and one JSON artifact, zero duplicate logical
publications, and the retry returns the existing publication. This claims one
logical publication per ``idempotency_key`` in this SQLite sink, not
exactly-once Activity execution.
"""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path

import fault_harness
import pytest
from temporalio.worker import Worker

from openviking_agent.temporal.models import (
    ACTIVITY_ERROR_STORAGE,
    STATUS_SUCCEEDED,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow


@pytest.mark.asyncio
async def test_publication_committed_ack_lost_retries_without_duplicate(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job()
    key = f"{job.job_id}:publish:final"
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(
            [
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_TOOL,
                    tool_name="keyword_search",
                    arguments={"query": "ozempic"},
                ),
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=1,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="The final answer.",
                ),
            ]
        ),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="publish_report",
                    action=fault_harness.FAULT_COMMIT_THEN_FAIL,
                    attempt=1,
                    error_type=ACTIVITY_ERROR_STORAGE,
                    message="publication committed but acknowledgment lost",
                    retryable=True,
                ),
            )
        ),
        label="worker-1",
    )
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run,
            job,
            id=job.job_id,
            task_queue=task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        state = await handle.query(AgentJobWorkflow.get_state)
        history = await fault_harness.fetch_history_events(handle)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "The final answer."
    assert result.publication is not None
    assert result.publication.duplicate is True
    assert result.publication.idempotency_key == key

    records = harness.recorder.events
    started = fault_harness.filter_records(
        records, event="started", activity="publish_report"
    )
    assert [record.attempt for record in started] == [1, 2]
    # Every attempt carries the identical side-effect input, including the
    # stable idempotency key fixed by the Workflow.
    assert started[0].data["input_json"] == started[1].data["input_json"]
    assert {record.data["idempotency_key"] for record in started} == {key}

    committed = fault_harness.filter_records(
        records, event="committed", activity="publish_report"
    )
    assert [record.data["duplicate"] for record in committed] == [False, True]
    publication_id = committed[0].data["publication_id"]
    assert committed[1].data["publication_id"] == publication_id

    failed = fault_harness.filter_records(
        records, event="failed", activity="publish_report"
    )
    assert len(failed) == 1
    assert failed[0].attempt == 1
    assert failed[0].data["error_type"] == ACTIVITY_ERROR_STORAGE
    assert failed[0].data["retryable"] is True

    # Exactly one logical publication row and one artifact.
    with sqlite3.connect(storage_env / "publications.db") as conn:
        rows = conn.execute(
            "SELECT idempotency_key, publication_id FROM publications"
        ).fetchall()
    assert rows == [(key, publication_id)]
    duplicate_logical_publications = len(rows) - len({row[0] for row in rows})
    assert duplicate_logical_publications == 0

    artifacts = sorted((storage_env / "publications").glob("*.json"))
    assert len(artifacts) == 1
    assert fault_harness.uri_to_path(result.publication.uri) == artifacts[0]
    assert result.publication.publication_id == publication_id
    assert fault_harness.uri_to_path(result.report_uri).is_file()

    summary = fault_harness.summarize_activity_history(history)
    publish_events = fault_harness.select_history_events(
        summary, activity_type="publish_report"
    )
    # One Activity Execution for the logical publication: the server records
    # the successful retry as Started(attempt=2) carrying the lost
    # acknowledgment failure from the previous attempt.
    assert [entry.event for entry in publish_events] == [
        "scheduled",
        "started",
        "completed",
    ]
    started_entry = publish_events[1]
    assert started_entry.attempt == 2
    assert started_entry.last_failure_type == ACTIVITY_ERROR_STORAGE
    assert started_entry.last_failure_message == (
        "publication committed but acknowledgment lost"
    )

    assert len(state.completed_steps) == 2
    assert state.completed_steps[-1].result_ref == result.report_uri
