# Part 2 — Experiments and Measurements (Temporal)

This report records the Part 2 experiments for the event-driven job lifecycle:
environment, configuration, run identifiers, raw measurement files, result
tables, limitations and reproduction commands. All measurements are
deterministic and simulated (deterministic fake LLM/tool Activities; no real
model, API key or OpenViking corpus is used). Token usage is
`not applicable (simulated)` and monetary cost is `not reported (pricing
unknown)`. Part 3 (fair scheduling, concurrency/admission limits and the
load/FIFO comparison) is not part of this report and remains pending.

## 1. Environment

| Item | Value |
| --- | --- |
| Platform | Windows (`win32`), PowerShell 7.7.1 (`pwsh`) |
| Python | 3.12.10 |
| `uv` | 0.13.7 |
| `temporalio` (locked) | 1.38.0 (`uv.lock`) |
| Temporal CLI | `temporal.exe` on PATH (dev server) |
| Temporal Server | already-running dev server on `localhost:7233` (UI `localhost:8233`); the experiment does not start another server |
| OpenViking | not used (simulated Activities) |
| Model / API key | not used (simulated Activities); secrets remain in `.env`/environment and are never printed |
| Run date | 2026-12-22 (UTC) |

The experiment connects to the already-running Temporal Server and restarts
Workers only (scenario 6), not the Temporal Server. The local dev server's
default persistence is not durable across a Temporal Server restart; a
production deployment must use durable Temporal Server persistence (see the
README storage durability assumptions).

## 2. Configuration

| Setting | Value |
| --- | --- |
| Experiment runner | `tests/temporal/part2_experiment.py` |
| Repetitions per scenario | 5 (each repetition: fresh job, unique task queue, isolated temp storage) |
| Job defaults (`fault_harness.make_job()`) | `tenant_id=tenant-test`, `question="Who is the individual?"`, `deadline_seconds=120.0` (1.0s for the timeout scenarios), `max_steps=16`, `priority=0`, `require_approval=True`, `document_ids=[]` |
| Task queue | unique per repetition (`exp-p2-<scenario>-<uuid8>`) |
| Activities | deterministic fake `decide_next_action`/`execute_tool`; real `save_draft`/`save_final_report`/`publish_report` against isolated temp storage |
| Workers | scenarios 1-5, invalid-transition and cancellation runs: in-process `Worker` connected to the running server; scenario 6: real `tests/temporal/worker_process.py` subprocesses (hard-kill + replacement) |
| Retry policy | initial 1s, coefficient 2.0, max interval 15s; `decide_next_action` 3 attempts, `execute_tool` 3, `save_draft` 3, `save_final_report` 3, `publish_report` 5 |
| Timeouts | `decide_next_action` 120s/5min; `execute_tool`/`save_draft`/`save_final_report`/`publish_report` 30s/2min; both capped by remaining deadline |
| Non-retryable error types | `InvalidInput`, `PermissionDenied`, `ConfigurationError` |
| Approval wait | no separate timeout: bounded by the remaining job deadline (`wait_condition(timeout=remaining)`) |
| Token usage | not applicable (simulated) |
| Monetary cost | not reported (pricing unknown) |

### 2.1 Measurement points

| Metric | Start point | End point |
| --- | --- | --- |
| Event receipt → state transition latency (primary) | Workflow log `event_received` record timestamp (UTC `record.created`), emitted inside `submit_event` when the update handler processes the event | Workflow log `state_transition` record timestamp (UTC `record.created`), emitted by `_transition` when the Workflow applies the `WAITING_EVENT → RUNNING`/`FAILED` transition after the durable wait resumes |
| Event submission → state transition latency (secondary) | client-side UTC timestamp immediately before `WorkflowHandle.execute_update(submit_event, event)` | same Workflow `state_transition` record timestamp |
| Cancellation stop time | immediately before `WorkflowHandle.cancel(reason=...)` (client-side UTC); the cancellation boundary is the `WorkflowExecutionCancelRequested` history event | last harness Activity record timestamp at or after the cancel request (processing stopped); no Activity record after the request means processing stopped at the request |
| Cancellation close time | same start point | when the experiment observes the execution closed after the cancel request (client-side UTC) |

Percentiles use the nearest-rank method (deterministic, no interpolation):
`p50`/`p95` are the `ceil(p/100 * n)`-th sorted observation. The absolute
number of observations `n` is reported with every percentile. Local elapsed
durations use `time.monotonic()`; cross-process correlation uses UTC
timestamps (`time.time()` / `datetime.now(UTC)` / Temporal history event
times).

## 3. Run identifiers

Experiment run ID: `part2-20261222T070057Z-7e01ca` (generated
2026-12-22T07:02:14.605279+00:00; 5 repetitions per scenario).

Per-scenario run IDs follow
`part2-20261222T070057Z-7e01ca-<scenario>-r1` … `-r5`. The first repetition's
job ID / Workflow run ID is listed below; all five repetitions' job IDs,
Workflow run IDs, timestamps and raw files are in
`docs/measurements/part2-runs.json`.

| Scenario | Run ID prefix | Rep 1 job ID / Workflow ID | Rep 1 Workflow run ID |
| --- | --- | --- | --- |
| `approval_on_time` | `part2-20261222T070057Z-7e01ca-approval_on_time-r{1..5}` | `job-637bac8385d2` | `01a29c8d-a5d8-77fe-a999-99e3f15670d1` |
| `approval_missing_timeout` | `part2-20261222T070057Z-7e01ca-approval_missing_timeout-r{1..5}` | `job-d286bed993a8` | `01a29c8d-ab5e-7e9b-b0c9-585819510722` |
| `duplicate_event` | `part2-20261222T070057Z-7e01ca-duplicate_event-r{1..5}` | `job-b1a38c900657` | `01a29c8d-c240-7a16-9000-f22c17e1319a` |
| `invalid_transition_events` | `part2-20261222T070057Z-7e01ca-invalid_transition_events-r{1..5}` | `job-8bf692fb99b7` | `01a29c8d-ef2b-7443-8890-3f331475e6e5` |
| `late_approval_after_cancel` | `part2-20261222T070057Z-7e01ca-late_approval_after_cancel-r{1..5}` | `job-5cd1fde64916` | `01a29c8e-1e24-753d-af57-2d318e883643` |
| `late_approval_after_timeout` | `part2-20261222T070057Z-7e01ca-late_approval_after_timeout-r{1..5}` | `job-048d6c0d773a` | `01a29c8e-215f-74f1-8c1c-7ddf6a1889be` |
| `race_approval_cancel_completion` | `part2-20261222T070057Z-7e01ca-race_approval_cancel_completion-r{1..5}` | `job-7e01fb23d899` | `01a29c8e-37f1-77d9-bc6b-d772a40ad79e` |
| `worker_restart_while_waiting` | `part2-20261222T070057Z-7e01ca-worker_restart_while_waiting-r{1..5}` | `job-a7846b40f5c8` | `01a29c8e-45c3-721e-8a77-9a620d4994c1` |
| `cancel_while_queued` | `part2-20261222T070057Z-7e01ca-cancel_while_queued-r{1..5}` | `job-0528d33850bb` | `01a29c8e-c7a4-7877-84b9-42b7107beb1a` |
| `cancel_while_running` | `part2-20261222T070057Z-7e01ca-cancel_while_running-r{1..5}` | `job-bacd1ba17341` | `01a29c8e-c9d3-78c0-ba8c-caab8a1355a1` |
| `cancel_while_waiting` | `part2-20261222T070057Z-7e01ca-cancel_while_waiting-r{1..5}` | `job-e866f0e43f51` | `01a29c8e-cc60-795c-b73b-0de2de3d4264` |

## 4. Raw measurement files

| File | Contents |
| --- | --- |
| `docs/measurements/part2-runs.json` | Full structured records for all 11 scenarios × 5 repetitions (configuration, measurement points, per-run timestamps, event counts, latency observations, cancellation metrics, attempts, publication counts, history evidence) |
| `docs/measurements/part2-runs.csv` | Flat per-scenario metrics table (p50/p95 with observation counts, duplicate/late/invalid/terminal-change counts, cancellation stop/close, publication counts) |
| `docs/measurements/raw/<run_id>/events.jsonl` | Per-run Activity attempt recorder (started/completed/failed/cancelled/committed/worker_ready events with UTC timestamps) |
| `docs/measurements/raw/<run_id>/history.json` | Per-run Temporal history summary (scheduled/started/completed/failed/timed_out/canceled, attempt, identity, last_failure, retry_state) |
| `docs/measurements/raw/<run_id>/workflow-logs.jsonl` | Per-run Workflow structured log records with UTC timestamps (`event_received`, `state_transition`, `job_finished`, `cancellation_observed`, …) |

`<run_id>` is the per-repetition run ID from §3 (for example
`part2-20261222T070057Z-7e01ca-approval_on_time-r1`). 55 raw run directories
exist (11 scenarios × 5 repetitions).


## 5. Results

All 11 scenarios × 5 repetitions completed with the expected terminal outcome
and the experiment's assertions passed (exit code 0). Token usage is
`not applicable (simulated)` and monetary cost is `not reported (pricing
unknown)` for every run.

### 5.1 Scenario outcomes, completion and publication

| Scenario | Status (5 reps) | Terminal reason | Completion duration p50 / p95 (s, monotonic) | Event counts (submitted / accepted / duplicate / late / invalid) | Activity attempts (5 reps) | Publication rows / duplicate logical publications |
| --- | --- | --- | ---: | --- | --- | ---: |
| `approval_on_time` | `SUCCEEDED` ×5 | none | 0.234 / 0.235 | 5 / 5 / 0 / 0 / 0 | decide 10, save_draft 5, save_final 5, publish 5 | 5 / 0 |
| `approval_missing_timeout` | `TIMED_OUT` ×5 | `deadline_expired` | 1.094 / 1.125 | 0 / 0 / 0 / 0 / 0 | decide 5, save_draft 5 | 0 / 0 |
| `duplicate_event` | `SUCCEEDED` ×5 | none | 2.234 / 2.281 | 10 / 5 / 5 / 0 / 0 | decide 10, save_draft 5, save_final 5, publish 5 | 5 / 0 |
| `invalid_transition_events` | `SUCCEEDED` ×5 | none | 2.344 / 2.375 | 35 / 5 / 0 / 5 / 25 | decide 10, save_draft 5, save_final 5, publish 5 | 5 / 0 |
| `late_approval_after_cancel` | `CANCELLED` ×5 | `cancelled` | 0.125 / 0.140 | 5 / 0 / 0 / 5 / 0 | decide 5, save_draft 5 | 0 / 0 |
| `late_approval_after_timeout` | `TIMED_OUT` ×5 | `deadline_expired` | 1.109 / 1.110 | 5 / 0 / 0 / 5 / 0 | decide 5, save_draft 5 | 0 / 0 |
| `race_approval_cancel_completion` | `CANCELLED` ×5 | `cancelled` | 0.141 / 0.156 | 10 / 5 / 0 / 5 / 0 | decide 5, save_draft 5 | 0 / 0 |
| `worker_restart_while_waiting` | `SUCCEEDED` ×5 | none | 4.141 / 4.484 | 5 / 5 / 0 / 0 / 0 | decide 10, save_draft 5, save_final 5, publish 5 | 5 / 0 |
| `cancel_while_queued` | `CANCELLED` ×5 | `cancelled` | 0.079 / 0.110 | 0 / 0 / 0 / 0 / 0 | none | 0 / 0 |
| `cancel_while_running` | `CANCELLED` ×5 | `cancelled` | 0.094 / 0.094 | 0 / 0 / 0 / 0 / 0 | decide 5 | 0 / 0 |
| `cancel_while_waiting` | `CANCELLED` ×5 | `cancelled` | 0.110 / 0.141 | 0 / 0 / 0 / 0 / 0 | decide 5, save_draft 5 | 0 / 0 |

Notes:
- `approval_on_time`: the approval arrived on time; the job continued
  (`WAITING_EVENT → RUNNING`) and completed (`SUCCEEDED`), 2 steps, one
  publication per repetition (`duplicate=False`).
- `approval_missing_timeout`: no approval arrived; the durable wait timed out
  at the 1.0s deadline (`TIMED_OUT` / `deadline_expired`), 0 steps, draft
  preserved, no publication.
- `duplicate_event`: the same `event_id` was delivered twice; the second
  delivery was rejected as `duplicate_event` (5 duplicates across 5 reps), one
  `WAITING_EVENT → RUNNING` transition and one publication per repetition.
- `invalid_transition_events`: 5 invalid-transition rejections per repetition
  (25 total): `not_waiting_for_approval` (event while `RUNNING`),
  `job_id_mismatch`, `unsupported_event_type`, `approval_id_mismatch`,
  `invalid_decision`; then one accepted event, then one late event after the
  terminal state (5 late events total, rejected by the closed execution). The
  terminal state did not change.
- `late_approval_after_cancel`: the job was cancelled while waiting; the late
  approval was rejected (5 late events) and the terminal `CANCELLED` state did
  not change; no publication.
- `late_approval_after_timeout`: the job timed out at its deadline; the late
  approval was rejected (5 late events) and the terminal `TIMED_OUT` state did
  not change; no publication.
- `race_approval_cancel_completion`: approval and cancellation were delivered
  concurrently; the documented race rule resolved the outcome to `CANCELLED`
  in all 5 repetitions; the late event after the terminal state was rejected
  (5 late events); no publication.
- `worker_restart_while_waiting`: Worker 1 was hard-killed while waiting;
  Worker 2 replayed the wait state (`approval_id`, `draft_uri`, `deadline_at`
  preserved), step 0 was not repeated, and the job resumed after the normal
  approval event (`SUCCEEDED`, 2 steps, one publication per repetition).
- `cancel_while_queued`: cancelled before any Worker started the job
  (`QUEUED → CANCELLED`), no Activity scheduled.
- `cancel_while_running`: cancelled during a slow step; the in-flight Activity
  was cancelled (`ACTIVITY_TASK_CANCEL_REQUESTED`) and no new step was
  launched.
- `cancel_while_waiting`: cancelled while waiting for approval; the durable
  wait was interrupted (`WAITING_EVENT → CANCELLED`), no publication.


### 5.2 Event receipt → state transition latency

Primary measurement: Workflow `event_received` log timestamp → Workflow
`state_transition` (`WAITING_EVENT → RUNNING`/`FAILED`) log timestamp.
Secondary measurement: client-side `execute_update` submission timestamp →
Workflow `state_transition` log timestamp. Percentiles are nearest-rank.

| Scenario | Primary observations `n` | Primary p50 (s) | Primary p95 (s) | Secondary observations `n` | Secondary p50 (s) | Secondary p95 (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `approval_on_time` | 5 | 0.000707 | 0.001323 | 5 | 0.007777 | 0.008411 |
| `approval_missing_timeout` | 0 | — | — | 0 | — | — |
| `duplicate_event` | 5 | 0.000970 | 0.001012 | 5 | 0.007252 | 0.012874 |
| `invalid_transition_events` | 5 | 0.000982 | 0.001539 | 5 | 0.008608 | 0.009818 |
| `late_approval_after_cancel` | 0 | — | — | 0 | — | — |
| `late_approval_after_timeout` | 0 | — | — | 0 | — | — |
| `race_approval_cancel_completion` | 5 | 0.000000 | 0.001000 | 5 | 0.007679 | 0.008639 |
| `worker_restart_while_waiting` | 5 | 0.002924 | 0.004929 | 5 | 0.011147 | 0.015499 |
| `cancel_while_queued` | 0 | — | — | 0 | — | — |
| `cancel_while_running` | 0 | — | — | 0 | — | — |
| `cancel_while_waiting` | 0 | — | — | 0 | — | — |

Notes:
- The primary latency is sub-millisecond because the accepted update handler
  and the resumed `wait_condition` run in the same Workflow task; the
  secondary latency includes the client RPC round-trip and Workflow task
  dispatch (single-digit milliseconds).
- Scenarios with no accepted event that triggers a `WAITING_EVENT` transition
  have `n = 0` (not applicable): the timeout scenarios receive no event, the
  late-event scenarios receive only rejected events, and the cancellation runs
  receive no event.
- `race_approval_cancel_completion`: the approval was accepted before the
  cancel was observed in all 5 repetitions, so each repetition produced one
  observation; the terminal outcome was still `CANCELLED`.
- `worker_restart_while_waiting`: the latency is measured from Worker 2's
  Workflow log file (`--log-file`), after the replacement Worker replayed the
  wait state and processed the approval event.

### 5.3 Duplicate/late events, invalid transitions and terminal changes

| Scenario | Duplicate events | Late events | Invalid state transitions | Terminal-state changes | Rejected events by reason (5 reps) |
| --- | ---: | ---: | ---: | ---: | --- |
| `approval_on_time` | 0 | 0 | 0 | 0 | none |
| `approval_missing_timeout` | 0 | 0 | 0 | 0 | none |
| `duplicate_event` | 5 | 0 | 0 | 0 | `duplicate_event` 5 |
| `invalid_transition_events` | 0 | 5 | 25 | 0 | `not_waiting_for_approval` 5, `job_id_mismatch` 5, `unsupported_event_type` 5, `approval_id_mismatch` 5, `invalid_decision` 5, `error` (closed execution) 5 |
| `late_approval_after_cancel` | 0 | 5 | 0 | 0 | `error` (closed execution) 5 |
| `late_approval_after_timeout` | 0 | 5 | 0 | 0 | `error` (closed execution) 5 |
| `race_approval_cancel_completion` | 0 | 5 | 0 | 0 | `error` (closed execution) 5 |
| `worker_restart_while_waiting` | 0 | 0 | 0 | 0 | none |
| `cancel_while_queued` | 0 | 0 | 0 | 0 | none |
| `cancel_while_running` | 0 | 0 | 0 | 0 | none |
| `cancel_while_waiting` | 0 | 0 | 0 | 0 | none |

Definitions:
- **Duplicate event**: an event rejected with `duplicate_event` (the `event_id`
  was already accepted).
- **Late event**: an event rejected with `job_terminal` or rejected by the
  Temporal server because the execution was already closed (`error`).
- **Invalid state transition**: an event rejected with a machine-readable
  invalid-transition reason (`not_initialized`, `job_id_mismatch`,
  `deadline_expired`, `not_waiting_for_approval`, `unsupported_event_type`,
  `approval_id_mismatch`, `invalid_decision`). No `_transition` call raised
  `RuntimeError` in any run.
- **Terminal-state change**: a `state_transition` log after the first
  `job_finished` log, or a change to the terminal status/result after a late
  event or a second cancel. Expected 0; observed 0 in every run.


### 5.4 Cancellation stop time

Start point: immediately before `WorkflowHandle.cancel(reason=...)`
(client-side UTC). End point (stop): last harness Activity record timestamp at
or after the cancel request; no Activity record after the request means
processing stopped at the request (`stop_seconds = 0.0`). End point (close):
when the experiment observed the execution closed. The cancellation boundary
is the `WorkflowExecutionCancelRequested` history event; the Workflow observes
it at the pending `await` and stops launching new steps.

| Scenario | Observations `n` | Stop p50 / p95 (s) | Close p50 (s) | Boundary history events (rep 1) |
| --- | ---: | ---: | ---: | --- |
| `late_approval_after_cancel` | 5 | 0.000 / 0.000 | 0.013577 | `WORKFLOW_EXECUTION_CANCEL_REQUESTED`, `WORKFLOW_EXECUTION_CANCELED` |
| `race_approval_cancel_completion` | 5 | 0.000 / 0.000 | 0.020884 | `WORKFLOW_EXECUTION_CANCEL_REQUESTED`, `WORKFLOW_EXECUTION_CANCELED` |
| `cancel_while_queued` | 5 | 0.000 / 0.000 | 0.075789 | `WORKFLOW_EXECUTION_CANCEL_REQUESTED`, `WORKFLOW_EXECUTION_CANCELED` |
| `cancel_while_running` | 5 | 0.000 / 0.000 | 0.016130 | `WORKFLOW_EXECUTION_CANCEL_REQUESTED`, `ACTIVITY_TASK_CANCEL_REQUESTED`, `WORKFLOW_EXECUTION_CANCELED` |
| `cancel_while_waiting` | 5 | 0.000 / 0.000 | 0.014786 | `WORKFLOW_EXECUTION_CANCEL_REQUESTED`, `WORKFLOW_EXECUTION_CANCELED` |

Notes:
- `stop_seconds = 0.0` in every cancellation run: no harness Activity record
  was written at or after the cancel request. In `cancel_while_running` the
  in-flight `decide_next_action` was cancelled (`ACTIVITY_TASK_CANCEL_REQUESTED`)
  and no new step was launched; in `cancel_while_queued` no Activity was ever
  scheduled; in `cancel_while_waiting` the durable wait was interrupted.
- `close_seconds` is the client-observed time from the cancel request until
  the execution was closed. The table shows the p50; `part2-runs.json` has
  `n`, `p50`, `p95`, `min`, `max` for both stop and close.
- The cancellation boundary is the `WorkflowExecutionCancelRequested` history
  event. The Workflow observes it at the pending `await`; from that point no
  new Activity is scheduled, a late Activity result is discarded, and no new
  publication is created. Completed `save_draft`/`save_final_report` files and
  any already-committed publication remain (no compensation is required; the
  publication idempotency key prevents duplicates).


## 6. Limitations and guarantee boundaries

- **Simulated measurements.** All Part 2 measurements use deterministic
  simulated Activities; no real LLM/API call is made and no token usage or
  cost is measured. Token usage is `not applicable (simulated)`; monetary cost
  is `not reported (pricing unknown)`. No cost is estimated.
- **Latency measurement points.** The primary event-receipt → state-transition
  latency is measured between two Workflow log records in the same Worker
  process; it is sub-millisecond because the update handler and the resumed
  `wait_condition` run in the same Workflow task. The secondary client-side
  latency includes the RPC round-trip and Workflow task dispatch. Both are
  wall-clock (`time.time()`) timestamps; the clock resolution bounds the
  smallest observable difference (a `0.0` value means the two records share
  the same clock reading).
- **Race ordering.** In `race_approval_cancel_completion` the approval and
  cancellation are delivered concurrently; the exact ordering is
  nondeterministic, but the documented race-resolution rule makes the terminal
  outcome deterministic (`CANCELLED`). In all 5 repetitions the approval was
  accepted before the cancel was observed and the job still ended `CANCELLED`.
- **Cancellation stop time.** `stop_seconds = 0.0` means no harness Activity
  record was written at or after the cancel request; it does not claim that an
  in-flight external call was interrupted immediately. Activities use
  `CancellationType.TRY_CANCEL`: the cancellation request is sent to the
  in-flight Activity and the Workflow does not wait for it to confirm. A
  blocking external call may run until it returns or hits its timeout; a late
  result is discarded by the closed Workflow.
- **Worker restart.** Scenario 6 restarts Workers only, not the Temporal
  Server. The local dev server's default persistence is not durable across a
  Temporal Server restart; production requires durable Temporal Server
  persistence for history/replay, timers and closed-execution retention.
- **Storage.** `REPORTS_DIR`, `PUBLICATIONS_DB` and `PUBLICATIONS_DIR` must
  survive Worker replacement and be shared by all Workers on the task queue.
  The experiment uses isolated temporary storage per repetition; the SQLite
  sink is local.
- **Guarantee boundary.** One logical publication per `idempotency_key` in the
  tested SQLite sink; no duplicate logical publication was observed in any
  run. LLM/tool Activities may execute more than once if their completion is
  uncertain; exactly-once Activity execution is not claimed. Terminal states
  are immutable: no terminal-state change was observed in any run.
- **Scope.** Part 3 (fair scheduling, concurrency/admission limits and the
  load/FIFO comparison) is not implemented or measured here and remains
  pending.

## 7. Reproduction commands and final checks

```bash
# Part 2 experiment against the already-running Temporal Server
# (TEMPORAL_ADDRESS or --address; default localhost:7233). It does not start
# another server; scenarios 1-5 and the cancellation runs use in-process
# Workers, scenario 6 uses real worker_process.py subprocesses. It writes
# docs/measurements/part2-runs.json, part2-runs.csv and raw/<run_id>/ files.
uv run --locked python tests/temporal/part2_experiment.py \
  --output-dir docs/measurements

# Optional explicit address / isolated work directory / run id / repetitions:
uv run --locked python tests/temporal/part2_experiment.py \
  --address localhost:7233 --work-dir C:\temp\part2-experiment \
  --output-dir docs/measurements --run-id part2-local --repetitions 5

# Part 2 automated suite (ephemeral WorkflowEnvironment, no model/API key)
uv run --locked pytest tests/temporal/test_part2_lifecycle.py -q
uv run --locked pytest tests/temporal/test_part2_cli.py -q
uv run --locked pytest tests/temporal/test_waiting_state_recovery.py -q

# Full suite and lint
uv run --locked pytest -q
uv run --locked ruff check src tests
```

Final-check evidence (recorded after the experiment):
- Part 2 experiment: exit code 0; all 11 scenarios × 5 repetitions matched the
  expected terminal outcomes and assertions.
- Full test suite: `uv run --locked pytest -q` → `211 passed in 148.48s`
  (includes the Part 1 failure/recovery tests and the Part 2 lifecycle/CLI/
  waiting-state tests).
- Lint: `uv run --locked ruff check src tests` → `All checks passed!`.
- Secret check: the configured `LLM_API_KEY` remains in `.env`/environment
  configuration; the simulated experiment makes no model call. A scan of 164
  generated files (this report, the README, `part2-runs.json`/`.csv` and the
  per-run raw files) found 0 occurrences of the configured key value.

