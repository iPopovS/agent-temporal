# Part 1 — Experiments and Measurements (Temporal)

This report records the Part 1 experiments for the durable agent-job harness:
environment, configuration, run identifiers, raw measurement files, result
tables, verification evidence and limitations. All failure/load measurements
are deterministic and simulated; the single real-LLM job is reported
separately and labelled `simulated: false`. Part 2 (event submission and
cancellation CLI, event-driven lifecycle experiments) and Part 3 (fair
scheduling and load comparison) are not part of this report.

## 1. Environment

| Item | Value |
| --- | --- |
| Platform | Windows (`win32`), PowerShell 7.7.1 (`pwsh`) |
| Python | 3.12.10 |
| `uv` | 0.13.7 |
| `temporalio` (locked) | 1.38.0 (`uv.lock`) |
| Temporal CLI | 1.10.2 (Server 1.32.3, UI 2.56.4) |
| Temporal Server | `temporal server start-dev` on `localhost:7233` (UI `localhost:8233`); no `--db-filename` (default development-server persistence) |
| OpenViking | `openviking-server` on `http://localhost:1933` |
| Model (real run) | `qwen/qwen3.5-flash-02-23` via `LLM_URL` host `api.kodikrouter.ru` (API key in `.env`, never printed) |
| Corpus | `data/multihoprag` (14,266 files, 44,208,902 bytes measured) |
| Run date | 2026-12-21 (UTC) |

The local Temporal dev server was started without `--db-filename`, so its
default persistence is not durable across a Temporal Server restart. The
experiments restart Workers only, not the Temporal Server. A production
deployment must use durable Temporal Server persistence (see the README
storage durability assumptions).

## 2. Configuration

### 2.1 Simulated scenarios (all six)

| Setting | Value |
| --- | --- |
| Job defaults (`fault_harness.make_job()`) | `tenant_id=tenant-test`, `question="Who is the individual?"`, `deadline_seconds=120.0`, `max_steps=16`, `priority=0`, `require_approval=False`, `document_ids=[]` |
| Task queue | unique per scenario (`exp-baseline-*`, `exp-between-steps-*`, `exp-during-activity-*`, `exp-lost-ack-*`, `exp-retry-exhaust-*`, `exp-permanent-error-*`) |
| Activities | deterministic fake `decide_next_action`/`execute_tool`; real `save_draft`/`save_final_report`/`publish_report` against isolated temp storage |
| Retry policy | initial 1s, coefficient 2.0, max interval 15s; `decide_next_action` 3 attempts, `execute_tool` 3, `save_draft` 3, `save_final_report` 3, `publish_report` 5 |
| Timeouts | `decide_next_action` 120s/5min; `execute_tool`/`save_draft`/`save_final_report`/`publish_report` 30s/2min; both capped by remaining deadline |
| Non-retryable error types | `InvalidInput`, `PermissionDenied`, `ConfigurationError` |
| Token usage | not applicable (simulated; no provider call) |
| Monetary cost | not reported (pricing unknown) |

### 2.2 Real-LLM job

| Setting | Value |
| --- | --- |
| Model | `qwen/qwen3.5-flash-02-23` |
| Question | "Who is the individual associated with the cryptocurrency industry facing a criminal trial?" |
| Tenant / idempotency key | `tenant-real-llm` / `part1-real-llm-real-llm-20261221T180029Z-1f5fc6` |
| Deadline / max steps / priority | 600s / 16 / 0 (CLI defaults) |
| Task queue | `openviking-agent-jobs` |
| Storage | `reports/part1-real-llm/` (`REPORTS_DIR`, `PUBLICATIONS_DB`, `PUBLICATIONS_DIR`) |
| Failure injection | none |
| Token usage | reported by provider (see §6) |
| Monetary cost | not reported (pricing unknown) |

## 3. Run identifiers

Experiment run ID: `part1-20261221T175638Z-07c239` (generated
2026-12-21T17:57:37Z).

| Scenario | Run ID | Job ID / Workflow ID | Workflow run ID | Task queue | Idempotency key |
| --- | --- | --- | --- | --- | --- |
| `baseline_no_failure` | `part1-20261221T175638Z-07c239-baseline` | `job-ba636da6e38d` | `01a299bf-9bae-7ab0-9389-e47d8f8438b8` | `exp-baseline-e8e58f69` | `tenant-test:job-ba636da6e38d` |
| `worker_terminated_between_steps` | `part1-20261221T175638Z-07c239-between-steps` | `job-f5b50910e683` | `01a299bf-a79e-7a9b-9948-7b5f330e61b0` | `exp-between-steps-6ce06fd5` | `tenant-test:job-f5b50910e683` |
| `worker_terminated_during_tool_activity` | `part1-20261221T175638Z-07c239-during-activity` | `job-9cb15081ed7d` | `01a299bf-ca69-70b0-b9e7-d830ada658c9` | `exp-during-activity-fa8d8840` | `tenant-test:job-9cb15081ed7d` |
| `publication_ack_lost` | `part1-20261221T175638Z-07c239-lost-ack` | `job-2b5596073501` | `01a299c0-501d-7ba1-8dfc-4d478b72233f` | `exp-lost-ack-21bdc3a1` | `tenant-test:job-2b5596073501` |
| `repeated_transient_failure_exhausted` | `part1-20261221T175638Z-07c239-retry-exhaust` | `job-b47644c21b9c` | `01a299c0-6042-7ca4-bde9-1e407e763aac` | `exp-retry-exhaust-ddc81f87` | `tenant-test:job-b47644c21b9c` |
| `permanent_error_control` | `part1-20261221T175638Z-07c239-permanent-error` | `job-72a18595b897` | `01a299c0-7735-715d-9eac-63dd145d46b9` | `exp-permanent-error-1f93ff7e` | `tenant-test:job-72a18595b897` |

Real-LLM run ID: `real-llm-20261221T180029Z-1f5fc6`.

| Field | Value |
| --- | --- |
| Job ID / Workflow ID | `job-f77367aa18699d101955a1e6cd6ed245` |
| Workflow run ID | `01a299c3-264a-765f-bfe8-80eed9e8d187` |
| Task queue | `openviking-agent-jobs` |
| Idempotency key | `part1-real-llm-real-llm-20261221T180029Z-1f5fc6` |
| Publication idempotency key | `job-f77367aa18699d101955a1e6cd6ed245:publish:final` |
| Publication ID | `pub-8990c3948562a7b0` |

## 4. Raw measurement files

| File | Contents |
| --- | --- |
| `docs/measurements/part1-runs.json` | Full structured records for all six simulated scenarios (timestamps, attempts, publication counts, retry timing, history evidence, configuration) |
| `docs/measurements/part1-runs.csv` | Flat metrics table for the six simulated scenarios |
| `docs/measurements/raw/<run_id>/events.jsonl` | Per-run Activity attempt recorder (started/completed/failed/committed/worker_ready events with UTC timestamps) |
| `docs/measurements/raw/<run_id>/history.json` | Per-run Temporal history summary (scheduled/started/completed/failed/timed_out, attempt, identity, last_failure, retry_state) |
| `docs/measurements/part1-real-llm.json` | Full real-LLM record (environment, timestamps, attempts, token usage, publication verification, history evidence, secret scan) |
| `docs/measurements/part1-real-llm.csv` | Flat real-LLM metrics row |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/worker.log` | Production Worker log for the real run |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/worker-events.jsonl` | Parsed structured Worker events for the real job |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/history.json` | Real-run Temporal history summary |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/create.txt` | CLI `starter create` output |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/status-final.txt` | CLI `starter status` terminal output |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/status-polls.json` | All CLI `starter status` polls with UTC timestamps |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/report.md` | Final report file (`Sam Bankman-Fried`) |
| `docs/measurements/raw/real-llm-20261221T180029Z-1f5fc6/publication.json` | Publication JSON artifact |

## 5. Results — simulated scenarios

All six scenarios use deterministic simulated Activities; wall-clock timings
are real. Token usage is `not applicable (simulated; no provider call)` and
monetary cost is `not reported (pricing unknown)`.

### 5.1 Completion, recovery and attempts

| Scenario | Status | Start (UTC) | Completion (UTC) | Completion duration (monotonic, s) | Worker availability restored (UTC) | First resumed Activity (UTC) | Restored → resumed (s) | Activity attempts (decide / tool / save / publish) | Repeated computations | Publication rows / artifacts / duplicate logical publications |
| --- | --- | --- | --- | ---: | --- | --- | ---: | --- | --- | --- |
| `baseline_no_failure` | `SUCCEEDED` | 2026-12-21T17:56:41.000248+00:00 | 2026-12-21T17:56:41.191436+00:00 | 0.188 | — | — | — | 2 / 1 / 1 / 1 | 0 | 1 / 1 / 0 |
| `worker_terminated_between_steps` | `SUCCEEDED` | 2026-12-21T17:56:44.059844+00:00 | 2026-12-21T17:56:50.101158+00:00 | 6.047 | 2026-12-21T17:56:49.941986+00:00 | 2026-12-21T17:56:49.987851+00:00 | 0.046 | 2 / 1 / 1 / 1 | 0 | 1 / 1 / 0 |
| `worker_terminated_during_tool_activity` | `SUCCEEDED` | 2026-12-21T17:56:52.966497+00:00 | 2026-12-21T17:57:24.189101+00:00 | 31.235 | 2026-12-21T17:56:55.819611+00:00 | 2026-12-21T17:57:24.032397+00:00 | 28.213 | 2 / 2 / 1 / 1 | 1 tool attempt | 1 / 1 / 0 |
| `publication_ack_lost` | `SUCCEEDED` | 2026-12-21T17:57:27.195026+00:00 | 2026-12-21T17:57:28.404974+00:00 | 1.203 | — | — | — | 2 / 1 / 1 / 2 | 1 publish attempt | 1 / 1 / 0 |
| `repeated_transient_failure_exhausted` | `FAILED` | 2026-12-21T17:57:31.327944+00:00 | 2026-12-21T17:57:34.447552+00:00 | 3.110 | — | — | — | 1 / 3 / 0 / 0 | 2 tool attempts | 0 / 0 / 0 |
| `permanent_error_control` | `FAILED` | 2026-12-21T17:57:37.202128+00:00 | 2026-12-21T17:57:37.288287+00:00 | 0.094 | — | — | — | 1 / 1 / 0 / 0 | 0 | 0 / 0 / 0 |

Notes:
- `worker_terminated_between_steps`: Worker 1's workflow-task role was stopped
  while the slow step-0 tool ran; step 0's `ActivityTaskCompleted` was recorded
  before Worker 1's activity role was stopped. Worker 2 started on the same
  task queue and resumed the existing Workflow without any approval, update,
  signal or manual state change. Step 0 was not repeated
  (`step_0_attempts_after_restart = 0`). Worker down time (Worker 1 fully
  stopped → Worker 2 ready) was 2.816s; workflow-task role stopped → step 0
  recorded was 2.998s; step 0 recorded → step 1 started was 2.855s;
  replacement Worker ready → resumed processing was 0.037s (ready-file
  timestamp) / 0.046s (recorder `worker_ready` event).
- `worker_terminated_during_tool_activity`: Worker 1 was hard-killed during
  `execute_tool` attempt 1 (60s simulated sleep). The configured 30s
  Start-To-Close timeout detected the lost attempt; the retry started 31.006s
  after the lost attempt started (30s timeout + 1s initial backoff). Worker
  down time was 2.791s; replacement Worker ready → retry started was 28.200s;
  retry started → completion was 0.157s. The lost attempt's external outcome is
  uncertain; the simulated tool call ran twice (attempts `[1, 2]`, identical
  `ToolInput`).
- `publication_ack_lost`: `publish_report` attempt 1 committed to the real
  SQLite sink and then failed before returning the Activity result; attempt 2
  used the identical `PublishInput`/idempotency key and returned
  `duplicate=True` with the same `publication_id` (`pub-f41df6cc26839594`).
  Commit duplicate flags were `[false, true]`; observed retry gap was 1.014s.
- `repeated_transient_failure_exhausted`: `execute_tool` failed every attempt
  with `ToolError: tool backend unavailable`; attempts `[1, 2, 3]` (configured
  `maximum_attempts=3`), observed retry gaps 1.010s and 2.013s (configured 1s
  then 2s). Terminal `FAILED` with
  `activity_failed:execute_tool:ToolError: tool backend unavailable`; history
  `RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED`; no publication.
- `permanent_error_control`: `execute_tool` failed with
  `InvalidInput: Unknown tool: not_a_tool`; one attempt, no retry delay,
  terminal `FAILED` with
  `activity_failed:execute_tool:InvalidInput: Unknown tool: not_a_tool`;
  history `RETRY_STATE_NON_RETRYABLE_FAILURE`; no publication.

### 5.2 Configured vs observed retry timing and terminal reasons

| Scenario | Relevant Activity | Configured retry delays (s) | Observed retry timing (s) | Terminal reason / retry state |
| --- | --- | --- | --- | --- |
| `baseline_no_failure` | — | `decide_next_action` [1, 2]; `execute_tool` [1, 2]; `save_draft` [1, 2]; `save_final_report` [1, 2]; `publish_report` [1, 2, 4, 8] | none (no retries) | `SUCCEEDED` |
| `worker_terminated_between_steps` | — | same | none (no retries; Worker restart recovery only) | `SUCCEEDED` |
| `worker_terminated_during_tool_activity` | `execute_tool` | [1, 2] | lost attempt start → retry start 31.006 (30s Start-To-Close timeout + 1s initial backoff) | `SUCCEEDED`; history `ActivityTaskStarted(attempt=2)` carries `TIMEOUT_TYPE_START_TO_CLOSE` / `activity StartToClose timeout` |
| `publication_ack_lost` | `publish_report` | [1, 2, 4, 8] | failure → retry start 1.014 | `SUCCEEDED`; history `ActivityTaskStarted(attempt=2)` carries `StorageError` / `publication committed but acknowledgment lost` |
| `repeated_transient_failure_exhausted` | `execute_tool` | [1, 2] | failure → retry start 1.010, then 2.013 | `FAILED`; `activity_failed:execute_tool:ToolError: tool backend unavailable`; `RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED` |
| `permanent_error_control` | `execute_tool` | [1, 2] | none (no retry) | `FAILED`; `activity_failed:execute_tool:InvalidInput: Unknown tool: not_a_tool`; `RETRY_STATE_NON_RETRYABLE_FAILURE` |

### 5.3 Temporal history evidence

| Scenario | Activity history (event, activity, attempt, identity) |
| --- | --- |
| `baseline_no_failure` | `decide_next_action` scheduled/started(1)/completed; `execute_tool` scheduled/started(1)/completed; `decide_next_action` scheduled/started(1)/completed; `save_final_report` scheduled/started(1)/completed; `publish_report` scheduled/started(1)/completed (identity `baseline-worker-24548`) |
| `worker_terminated_between_steps` | `decide_next_action` and `execute_tool` scheduled/started(1)/completed on `worker-1-23636`; `decide_next_action`, `save_final_report`, `publish_report` scheduled/started(1)/completed on `worker-2-26440`; no failed/timed-out/canceled events |
| `worker_terminated_during_tool_activity` | `decide_next_action` step 0 on `worker-1-9124`; `execute_tool` scheduled, started(attempt=2, identity `worker-2-4156`, `last_failure_timeout_type=TIMEOUT_TYPE_START_TO_CLOSE`, `last_failure_message="activity StartToClose timeout"`), completed; step 1 `decide_next_action`, `save_final_report`, `publish_report` on `worker-2-4156` |
| `publication_ack_lost` | `publish_report` scheduled, started(attempt=2, identity `worker-1-25148`, `last_failure_type=StorageError`, `last_failure_message="publication committed but acknowledgment lost"`), completed |
| `repeated_transient_failure_exhausted` | `execute_tool` scheduled, started(attempt=3, `last_failure_type=ToolError`, `last_failure_message="tool backend unavailable"`), failed(`failure_type=ToolError`, `failure_message="tool backend unavailable"`, `retry_state=RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED`) |
| `permanent_error_control` | `execute_tool` scheduled, started(attempt=1), failed(`failure_type=InvalidInput`, `failure_message="Unknown tool: not_a_tool"`, `retry_state=RETRY_STATE_NON_RETRYABLE_FAILURE`) |

## 6. Results — real-LLM job (separate, `simulated: false`)

| Field | Value |
| --- | --- |
| Run ID | `real-llm-20261221T180029Z-1f5fc6` |
| Model | `qwen/qwen3.5-flash-02-23` |
| Question | "Who is the individual associated with the cryptocurrency industry facing a criminal trial?" |
| Job ID / Workflow ID | `job-f77367aa18699d101955a1e6cd6ed245` |
| Workflow run ID | `01a299c3-264a-765f-bfe8-80eed9e8d187` |
| Status | `SUCCEEDED` |
| Steps completed | 3 |
| Start (UTC) | 2026-12-21T18:00:31.811104+00:00 |
| Completion (UTC) | 2026-12-21T18:00:52.341418+00:00 |
| Completion duration (monotonic) | 20.531s |
| Workflow start / close (UTC) | 2026-12-21T18:00:33.098417+00:00 / 2026-12-21T18:00:48.953691+00:00 |
| Activity attempts | `decide_next_action` 3, `execute_tool` 2, `save_final_report` 1, `publish_report` 1 |
| Repeated computations | 0 (all attempts 1) |
| LLM calls | 3 |
| Token usage | reported by provider: 7,928 input / 105 output / 8,033 total tokens (3 calls with usage, 0 without) |
| Monetary cost | not reported (pricing unknown) |
| Publication | 1 row for `job-f77367aa18699d101955a1e6cd6ed245:publish:final`, 1 artifact, 0 duplicate logical publications, `publication_id=pub-8990c3948562a7b0`, `duplicate=false` |
| Report | `Sam Bankman-Fried` at `reports/part1-real-llm/tenant-real-llm/job-f77367aa18699d101955a1e6cd6ed245/final.md` |
| Publication artifact | `reports/part1-real-llm/publications/pub-8990c3948562a7b0.json` |
| Secret scan | 8 files checked, 0 occurrences of the configured API key, `env_key_present=true`, `passed=true` |

Per-call usage from the Worker log:

| Step | Decision | Tool | Input tokens | Output tokens | Total tokens |
| ---: | --- | --- | ---: | ---: | ---: |
| 0 | `CALL_TOOL` | `keyword_search` | 1,663 | 41 | 1,704 |
| 1 | `CALL_TOOL` | `read_summary` | 3,079 | 59 | 3,138 |
| 2 | `COMPLETE` | — | 3,186 | 5 | 3,191 |
| **Total** | | | **7,928** | **105** | **8,033** |

Independent verification (from `part1-real-llm.json` and the raw files):
- CLI `starter create` printed `job_id`, `tenant_id`, `idempotency_key`,
  `created_at`, `deadline_at`, `priority`, `max_steps`, `status: accepted`.
- CLI `starter status` terminal output reported `workflow_status: COMPLETED`,
  `status: SUCCEEDED`, `steps_completed: 3`, report `Sam Bankman-Fried`,
  `report_uri`, `publication: pub-8990c3948562a7b0`,
  `publication_duplicate: false`.
- SQLite `publications` table has one row for the key with the same
  `publication_id` and `report_uri`; the JSON artifact exists and matches; the
  report file exists and contains `Sam Bankman-Fried`.
- Workflow history shows one `started` event per Activity Execution, all
  attempt 1, identity `25536@LAPTOP-VR0MSSPR`; no failed/timed-out events.
- The real run is separate from the simulated scenarios and is labelled
  `simulated: false` in `part1-real-llm.json`/`.csv`.

## 7. Limitations and guarantee boundaries

- **Simulated vs real.** All failure/load measurements are deterministic
  simulated Activities; no real LLM/API call or token consumption is measured
  in those runs. The single real-LLM job is a normal run with no failure
  injection; it demonstrates the real model/OpenViking path and provider
  usage reporting, not failure recovery with a real model.
- **Token usage and cost.** Simulated runs have no provider call, so token
  usage is `not applicable (simulated; no provider call)`. The real run's
  provider reported usage (7,928 input / 105 output / 8,033 total tokens).
  Monetary cost is `not reported (pricing unknown)`; no cost is estimated.
- **Timings.** Completion durations use `time.monotonic()`; cross-process
  timestamps use UTC (`time.time()`/history event times). Timings include
  Worker process startup (~2.8s worker-down in the restart scenarios) and the
  controllably slow simulated tool (3s between-steps, 60s during-Activity
  attempt 1). The during-Activity scenario waits the real 30s Start-To-Close
  timeout.
- **Temporal Server persistence.** The local `temporal server start-dev` was
  started without `--db-filename`; its default development-server persistence
  is not durable across a Temporal Server restart. The experiments restart
  Workers only, not the Temporal Server. Production requires durable Temporal
  Server persistence for history/replay, timers and closed-execution retention.
- **Storage.** `REPORTS_DIR`, `PUBLICATIONS_DB` and `PUBLICATIONS_DIR` must
  survive Worker replacement and be shared by all Workers on the task queue.
  The simulated experiment uses isolated temporary storage; the real run uses
  `reports/part1-real-llm/`. The SQLite sink is local; multi-host deployments
  need a shared mount with proper locking or a different `PublicationStore`.
- **Guarantee boundary.** One logical publication per `idempotency_key` in the
  tested SQLite sink. LLM/tool Activities may execute more than once if their
  completion is uncertain; repeated computation is not a duplicate publication.
  Exactly-once Activity execution is not claimed. Job-creation uniqueness
  relies on Temporal namespace retention of the closed execution.
- **Scope.** Part 2 (event submission/cancellation CLI, event-driven lifecycle
  experiments) and Part 3 (fair scheduling, concurrency/admission limits, load
  comparison) are not included in this report.

## 8. Reproduction commands and final checks

```bash
# Full test suite (178 passed in 106.20s on 2026-12-21)
uv run --locked pytest -q

# Lint (clean for src and tests; repo-wide ruff check . still reports the
# three pre-existing root tools.py findings UP045/RUF022, untouched)
uv run --locked ruff check src tests

# Simulated Part 1 experiment (all six scenarios; writes docs/measurements/)
uv run --locked python tests/temporal/worker_restart_experiment.py \
  --output-dir docs/measurements

# Separate real-LLM job (production Worker + CLI create/status)
uv run --locked python tests/temporal/real_llm_job.py \
  --output-dir docs/measurements
```

Final-check evidence:
- Full suite: `178 passed in 106.20s`; `ruff check src tests` clean.
- Real-LLM job: `SUCCEEDED`, 3 steps, 3 LLM calls, provider-reported usage
  (7,928 input / 105 output / 8,033 total tokens), 1 publication row, 1
  artifact, 0 duplicate logical publications; independently verified via
  SQLite, artifact JSON, report file, CLI `status` and Workflow history.
- Secret check: the configured `LLM_API_KEY` remains in `.env`/environment
  configuration; the real-run secret scan checked 8 generated files and found
  0 occurrences; the key is not printed in this report or the README.




