# Part 3 — Load Experiment and Measurements (Temporal)

This report records the Part 3 load experiment for backpressure and fair
scheduling: environment, configuration, run identifiers, raw measurement files,
result tables, trade-offs, limitations, the assignment's report answers and
reproduction commands. All measurements are deterministic and simulated
(deterministic fake LLM/tool Activities; no real model, API key or OpenViking
corpus is used). Token usage is `not applicable (simulated)` and monetary cost
is `not reported (pricing unknown)`. Temporal native Fairness is **not used**:
the scheduler's `fair`/`fifo` policies are the scheduling mechanism, so no
`matching.enableFairness=true` server flag is required and no negative control
is applicable.

## 1. Environment

| Item | Value |
| --- | --- |
| Platform | Windows (`win32`), PowerShell 7.7.1 (`pwsh`) |
| Python | 3.12.10 |
| `uv` | 0.13.7 |
| `temporalio` (locked) | 1.38.0 (`uv.lock`) |
| Temporal CLI | `temporal.exe` 1.10.2 (Server 1.32.3, UI 2.56.4) |
| Temporal Server | already-running dev server on `localhost:7233` (UI `localhost:8233`); the experiment does not start another server |
| OpenViking | not used (simulated Activities) |
| Model / API key | not used (simulated Activities); secrets remain in `.env`/environment and are never printed |
| Run date | 2026-12-22 (UTC) |
| Temporal Fairness | not used; no `matching.enableFairness=true` flag; no negative control applicable |

## 2. Configuration and settings

| Setting | Value |
| --- | --- |
| Experiment runner | `tests/temporal/part3_experiment.py` |
| Scheduler limits | `TOTAL_LIMIT=8`, `PER_USER_LIMIT=2`, `QUEUE_LIMIT=32`, `tick_seconds=1.0` |
| Policies | `fair` (equal-priority round-robin across tenants, FIFO within a tenant) and `fifo` (shared global FIFO, oldest eligible request; `PER_USER_LIMIT` kept) |
| Tenants | `tenant-heavy` (40% of jobs) + `tenant-a`, `tenant-b`, `tenant-c` (20% each); four tenants so `TOTAL_LIMIT=8` can be reached with `PER_USER_LIMIT=2` |
| Job classes (experiment-only) | `short` (1.0s step delay) and `long` (10.0s step delay); 2 logical steps per job (`CALL_TOOL` then `COMPLETE`); `job_class` is not in `JobInput`/production models; the manifest maps `job_id -> job_class` |
| Phases | steady 0–24s, 12 jobs (0.5 jobs/s, below capacity); burst 24–39s, 60 jobs (4.0 jobs/s, above capacity); recovery 39–59s, 8 jobs (0.4 jobs/s), followed by drain |
| Jobs per run | 80 (heavy 32, light 15–17 each; 40 short, 40 long) |
| Seeds / repetitions | 3 seeds: 20261223, 20261224, 20261225; 3 runs per policy (6 runs total) |
| Deadline | 120s (queue time counts) |
| Worker | one Activity Worker process (`worker_process.py --role activity`) with `max_concurrent_activities=12` (`total_limit + 4`, ≥ `total_limit`) and `max_concurrent_workflow_tasks=100`; in-process Workflow Worker for `AgentJobWorkflow` + `SchedulerWorkflow` (no activities) |
| Activities | deterministic fake `decide_next_action`/`execute_tool`; real `save_final_report`/`publish_report` against isolated temp storage |
| Sampling | `get_scheduler_state` every 0.5s |
| Token usage | not applicable (simulated) |
| Monetary cost | not reported (pricing unknown) |

### 2.1 Measurement points

| Metric | Start point | End point |
| --- | --- | --- |
| Waiting time (primary) | scheduler `request_permit` handler accepts the request and records `enqueued_at = workflow.now()` in `_enqueue_request` | scheduler `_grant_request` records `granted_at = workflow.now()` and emits `slot_granted` with `wait_seconds = granted_at - enqueued_at` |
| Step-start latency (secondary) | scheduler `permit_requested` log timestamp (wall clock, same machine) | first `decide_next_action` Activity `started` timestamp (Activity event log, wall clock) |
| Active steps | `active_total`/`active_steps` = granted/active permits (scheduler capacity tokens) | not a count of physically executing Activities |
| Executing Activities | Activity event log `started` timestamp | `completed`/`failed`/`cancelled` timestamp; overlapping intervals counted at each sample |
| Completion duration | client submission timestamp (`submitted_at_utc`) | `job_finished` Workflow log timestamp (`completed_at_utc`) |
| Throughput | earliest client submission (`first_submission_epoch`) | latest `job_finished` Workflow log timestamp (`last_completion_epoch`) |
| Max waiting time | max over `slot_granted` `wait_seconds` | also scheduler counter `max_wait_seconds` |
| Oldest queued age | `oldest_queued_age_seconds` from `get_scheduler_state` samples every 0.5s | max over samples; also scheduler counter `max_observed_queue_age_seconds` |
| Rejected jobs | job ends `FAILED` with `error=admission_rejected:queue_full` | `rejected_at_step_0` vs `rejected_later` from scheduler counters |
| Deadline-expired jobs | job ends `TIMED_OUT` with `error=deadline_expired` | `deadline_expired_while_queued` = `steps_completed == 0` |
| Share of processed work | `grants_by_user`, `completions_by_user`, `succeeded_by_user`, `permit_held_seconds_by_user`, `activity_execution_seconds_by_user` | divided by the corresponding totals |
| Publication | `committed` Activity records and the isolated SQLite `publications` table | duplicate logical publications = 0 (primary key); duplicate commits = `committed` records with `duplicate=True` |

Percentiles use the nearest-rank method (deterministic, no interpolation):
`p50`/`p95` are the `ceil(p/100 * n)`-th sorted observation. The absolute
number of observations `n` is reported with every percentile. Local elapsed
durations use `time.monotonic()`; cross-process correlation uses UTC timestamps
(`time.time()` / `datetime.now(UTC)` / Workflow log `record.created`).


## 3. Run identifiers

Experiment run ID: `part3-20261222T165814Z-919854` (started
2026-12-22T16:58:14Z, finished 2026-12-22T17:13:24Z; 3 seeds × 2 policies = 6
runs).

| Policy | Seed | Run ID | Task queue | Scheduler ID |
| --- | ---: | --- | --- | --- |
| `fair` | 20261223 | `part3-20261222T165814Z-919854-fair-s20261223` | `exp-p3-part3-20261222T165814Z-919854-fair-s20261223-3ac56d` | `agent-scheduler-7b461e39ad9e` |
| `fair` | 20261224 | `part3-20261222T165814Z-919854-fair-s20261224` | `exp-p3-part3-20261222T165814Z-919854-fair-s20261224-c7cc71` | `agent-scheduler-eb91c8c35c43` |
| `fair` | 20261225 | `part3-20261222T165814Z-919854-fair-s20261225` | `exp-p3-part3-20261222T165814Z-919854-fair-s20261225-8620e1` | `agent-scheduler-ef86d36e76e7` |
| `fifo` | 20261223 | `part3-20261222T165814Z-919854-fifo-s20261223` | `exp-p3-part3-20261222T165814Z-919854-fifo-s20261223-ae3002` | `agent-scheduler-37649abb5c61` |
| `fifo` | 20261224 | `part3-20261222T165814Z-919854-fifo-s20261224` | `exp-p3-part3-20261222T165814Z-919854-fifo-s20261224-cbb88b` | `agent-scheduler-c88d7097497b` |
| `fifo` | 20261225 | `part3-20261222T165814Z-919854-fifo-s20261225` | `exp-p3-part3-20261222T165814Z-919854-fifo-s20261225-245be3` | `agent-scheduler-f434bb7f068c` |

The full run IDs, task queues, scheduler IDs, job IDs, timestamps and raw files
are in `docs/measurements/part3-runs.json` and
`docs/measurements/raw/<run_id>/`. The logical job stream (tenant, class,
arrival offset, question) is identical for the `fair` and `fifo` runs of a
given seed; the job IDs are run-specific (the idempotency key includes the run
ID) so a closed Workflow ID is not reused across runs.

## 4. Raw measurement files

| File | Contents |
| --- | --- |
| `docs/measurements/part3-runs.json` | Full structured records for all 6 runs (configuration, measurement points, per-run metrics, per-job records, waiting observations, phase summaries, scheduler final state/history, assertions) and the pooled aggregate |
| `docs/measurements/part3-runs.csv` | Flat per-run metrics table |
| `docs/measurements/part3-waiting.csv` | Per-run × tenant × class × scope waiting-time stats (`n`, p50, p95, min, max, mean) |
| `docs/measurements/part3-share.csv` | Per-run × tenant share of submitted/grants/completions/succeeded/permit-held/Activity-execution work |
| `docs/measurements/part3-phases.csv` | Per-run × phase summary (queue length, active steps, executing Activities, submitted/completed/succeeded/rejected, grants, max wait, oldest queued age) |
| `docs/measurements/part3-jobs.csv` | Per-job records (timestamps, completion duration, status/error, attempts, publications, waiting times, permit-held/Activity-execution seconds) |
| `docs/measurements/raw/<run_id>/run.json` | Per-run full record |
| `docs/measurements/raw/<run_id>/manifest.json` | Seeded job stream (`job_id -> tenant, class, phase, arrival offset, question`) |
| `docs/measurements/raw/<run_id>/events.jsonl` | Activity event log (started/completed/failed/cancelled/committed with UTC timestamps) |
| `docs/measurements/raw/<run_id>/workflow-logs.jsonl` | Workflow structured logs (scheduler + job Workflows) with UTC timestamps |
| `docs/measurements/raw/<run_id>/scheduler-samples.jsonl` | Scheduler query samples every 0.5s (queue length, active steps, executing Activities, oldest queued age) |
| `docs/measurements/raw/<run_id>/history.json` | Scheduler history summary (event counts, history length, Continue-As-New count) |
| `docs/measurements/raw/<run_id>/harness-config.json` | Harness config (decision scripts, job classes/delays, event log path) |
| `docs/measurements/raw/<run_id>/scheduler-final.json` | Final `SchedulerStateView` snapshot |

`<run_id>` is the per-run ID from §3. 6 raw run directories exist (3 seeds × 2
policies).



## 5. Results

### 5.1 Run summary

| Policy | Seed | Jobs | Succeeded | Rejected | Deadline expired | Window (s) | Succeeded jobs/s | Terminal jobs/s | Max wait (s) | Max oldest queued age (s) | Max active steps | Max executing Activities | Max queue | Scheduler history | Assertions |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `fair` | 20261223 | 80 | 55 | 25 | 0 | 130.542 | 0.421 | 0.613 | 45.052 | 44.111 | 8 | 8 | 32 | 607 | 12/12 |
| `fair` | 20261224 | 80 | 53 | 27 | 0 | 131.203 | 0.404 | 0.610 | 44.106 | 43.422 | 8 | 8 | 32 | 680 | 12/12 |
| `fair` | 20261225 | 80 | 56 | 24 | 0 | 155.487 | 0.360 | 0.515 | 58.764 | 57.876 | 8 | 8 | 32 | 812 | 12/12 |
| `fifo` | 20261223 | 80 | 55 | 25 | 0 | 143.725 | 0.383 | 0.557 | 53.025 | 52.594 | 8 | 8 | 32 | 718 | 12/12 |
| `fifo` | 20261224 | 80 | 51 | 29 | 0 | 131.538 | 0.388 | 0.608 | 46.550 | 45.974 | 8 | 8 | 32 | 705 | 12/12 |
| `fifo` | 20261225 | 80 | 56 | 24 | 0 | 155.065 | 0.361 | 0.516 | 58.373 | 57.912 | 8 | 8 | 32 | 773 | 12/12 |

Notes:
- All 6 runs completed with 0 assertion failures (12 assertions per run, 72
  total). The assertions cover: all jobs terminal; `max_active_total <= 8`;
  `max_active_by_user <= 2`; `max_executing_activities <= 8`; no duplicate
  logical publications; no duplicate publication commits; publication rows ==
  succeeded jobs; rejected jobs == scheduler `rejected_total`; scheduler
  processed all `JobFinished`; `grants_total == sum(grants_by_user)`; policy
  matches; config matches.
- `max_active_by_user` was 2 for every tenant in every run (from
  `part3-runs.csv`); `duplicate_requests_total` and `duplicate_releases_total`
  were 0 in every run.
- The scheduler history length was 607–812 events; no Continue-As-New occurred
  (`continued_as_new=0`). The automated tests cover Continue-As-New.
- The throughput window is the earliest client submission to the latest
  `job_finished` Workflow log timestamp; the run wall-clock duration is longer
  (it includes the 59s arrival window and the drain).

### 5.2 p50/p95 waiting time by user and job class

Waiting time = enqueue -> permit grant (scheduler `workflow.now()`). `n` is the
absolute number of observations (permit = step 0 + step 1; first-step = step 0
only). Pooled across the 3 runs per policy.

**Fair policy**

| User | Class | Permit n | p50 (s) | p95 (s) | First-step n | p50 (s) | p95 (s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `tenant-heavy` | short | 68 | 38.370 | 56.151 | 35 | 26.511 | 46.256 |
| `tenant-heavy` | long | 69 | 32.070 | 54.162 | 35 | 15.049 | 45.924 |
| `tenant-a` | short | 34 | 3.759 | 19.899 | 17 | 3.759 | 16.247 |
| `tenant-a` | long | 31 | 5.295 | 15.756 | 16 | 0.000 | 15.756 |
| `tenant-b` | short | 34 | 16.404 | 24.398 | 17 | 12.996 | 25.339 |
| `tenant-b` | long | 38 | 12.735 | 23.166 | 20 | 9.654 | 18.305 |
| `tenant-c` | short | 32 | 10.284 | 20.089 | 16 | 4.451 | 20.089 |
| `tenant-c` | long | 29 | 5.699 | 18.496 | 15 | 1.299 | 18.973 |

**FIFO policy**

| User | Class | Permit n | p50 (s) | p95 (s) | First-step n | p50 (s) | p95 (s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `tenant-heavy` | short | 71 | 40.990 | 56.180 | 36 | 26.450 | 46.444 |
| `tenant-heavy` | long | 71 | 34.235 | 53.965 | 36 | 15.047 | 46.200 |
| `tenant-a` | short | 35 | 4.788 | 20.650 | 19 | 7.251 | 20.650 |
| `tenant-a` | long | 33 | 5.257 | 17.193 | 17 | 2.351 | 17.193 |
| `tenant-b` | short | 32 | 11.798 | 24.461 | 17 | 12.949 | 25.293 |
| `tenant-b` | long | 34 | 10.235 | 18.550 | 19 | 9.603 | 18.313 |
| `tenant-c` | short | 29 | 9.052 | 22.853 | 15 | 5.200 | 15.601 |
| `tenant-c` | long | 33 | 9.250 | 22.896 | 17 | 5.401 | 22.896 |

Notes:
- The heavy tenant (`tenant-heavy`, 40% of jobs) has the highest waiting times
  in both policies (permit p50 32–41s, p95 54–56s), because its backlog is the
  largest and `PER_USER_LIMIT=2` caps it at 2 of the 8 slots.
- The light tenants have lower waiting times (permit p50 3.8–16.4s, p95
  15.8–24.4s under fair; p50 4.8–11.8s, p95 17.2–24.5s under FIFO). The fair
  policy reduces the light-tenant p95 for `tenant-a` long (15.8s vs 17.2s),
  `tenant-c` long (18.5s vs 22.9s) and `tenant-c` short (20.1s vs 22.9s), while
  `tenant-b` long is higher under fair (23.2s vs 18.5s) and `tenant-b` short is
  similar (24.4s vs 24.5s). The heavy tenant's p95 is similar (54.2s vs 54.0s
  long; 56.2s vs 56.2s short).
- The per-user limit is the dominant isolation mechanism; the fair round-robin
  provides a modest reduction in some light-tenant tail waiting times at the
  cost of a slightly higher heavy-tenant tail in some cells. The differences
  are within the run-to-run variation (see `part3-waiting.csv` for per-run
  values).



### 5.3 Step-start latency (secondary)

Step-start latency = scheduler `permit_requested` log timestamp -> first
`decide_next_action` Activity `started` timestamp (wall clock). It is within
~0.1–0.3s of the waiting time in every cell (the grant signal + Workflow
scheduling + Activity dispatch overhead is small). Permit-scope values:

| Policy | User | Class | Permit n | p50 (s) | p95 (s) |
| --- | --- | --- | ---: | ---: | ---: |
| `fair` | `tenant-heavy` | short | 68 | 38.400 | 56.182 |
| `fair` | `tenant-heavy` | long | 69 | 32.100 | 54.205 |
| `fair` | `tenant-a` | short | 34 | 3.851 | 20.015 |
| `fair` | `tenant-a` | long | 31 | 5.345 | 15.787 |
| `fair` | `tenant-b` | short | 34 | 16.427 | 24.425 |
| `fair` | `tenant-b` | long | 38 | 12.825 | 23.192 |
| `fair` | `tenant-c` | short | 32 | 10.427 | 20.117 |
| `fair` | `tenant-c` | long | 29 | 5.941 | 18.519 |
| `fifo` | `tenant-heavy` | short | 71 | 41.133 | 56.201 |
| `fifo` | `tenant-heavy` | long | 71 | 34.265 | 54.112 |
| `fifo` | `tenant-a` | short | 35 | 4.845 | 20.793 |
| `fifo` | `tenant-a` | long | 33 | 5.350 | 17.213 |
| `fifo` | `tenant-b` | short | 32 | 11.820 | 24.484 |
| `fifo` | `tenant-b` | long | 34 | 10.401 | 18.618 |
| `fifo` | `tenant-c` | short | 29 | 9.301 | 22.997 |
| `fifo` | `tenant-c` | long | 33 | 9.397 | 23.035 |

The step-start latency confirms that the waiting time is dominated by queue
wait, not by post-grant dispatch.

### 5.4 Maximum waiting time and oldest queued age

| Policy | Seed | Max wait (s) | Max wait by user (s) | Max oldest queued age (sampled, s) | Max observed queue age (scheduler, s) |
| --- | ---: | ---: | --- | ---: | ---: |
| `fair` | 20261223 | 45.052 | heavy 45.052, b 23.596, c 22.663, a 19.899 | 44.111 | 44.111 |
| `fair` | 20261224 | 44.106 | heavy 44.106, a 20.808, c 19.617, b 18.545 | 43.422 | 43.759 |
| `fair` | 20261225 | 58.764 | heavy 58.764, b 25.339, c 13.482, a 12.439 | 57.876 | 57.876 |
| `fifo` | 20261223 | 53.025 | heavy 53.025, c 21.515, a 21.220, b 18.550 | 52.594 | 52.594 |
| `fifo` | 20261224 | 46.550 | heavy 46.550, c 29.616, a 20.650, b 18.198 | 45.974 | 45.974 |
| `fifo` | 20261225 | 58.373 | heavy 58.373, b 25.293, c 13.462, a 12.447 | 57.912 | 57.912 |

The heavy tenant's max wait is 44.1–58.8s (fair) / 46.5–58.4s (FIFO); the light
tenants' max wait is 12.4–25.3s (fair) / 12.4–29.6s (FIFO). The oldest queued
age tracks the max wait closely (admission is FIFO by arrival; the fair policy
changes grant order, not enqueue order). No job waited indefinitely; the queue
drained in every run.

### 5.5 Completed jobs per second (throughput)

| Policy | Seed | Succeeded | Terminal | Window (s) | Succeeded jobs/s | Terminal jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `fair` | 20261223 | 55 | 80 | 130.542 | 0.421 | 0.613 |
| `fair` | 20261224 | 53 | 80 | 131.203 | 0.404 | 0.610 |
| `fair` | 20261225 | 56 | 80 | 155.487 | 0.360 | 0.515 |
| `fifo` | 20261223 | 55 | 80 | 143.725 | 0.383 | 0.557 |
| `fifo` | 20261224 | 51 | 80 | 131.538 | 0.388 | 0.608 |
| `fifo` | 20261225 | 56 | 80 | 155.065 | 0.361 | 0.516 |

Pooled: fair 164 succeeded / 417.233s = 0.393 succeeded jobs/s (0.575 terminal
jobs/s); FIFO 162 succeeded / 430.328s = 0.376 succeeded jobs/s (0.558 terminal
jobs/s). The throughput is similar (same resources and limits); the fair
policy's pooled succeeded throughput is ~4% higher in this sample, within
run-to-run variation. The throughput is limited by the 8 slots and the 1s/10s
step durations, not by the ordering policy.



### 5.6 Queue length and active steps over time

Phase summary (pooled across 3 runs per policy; `max` = max across runs, `mean
queue` = mean of per-run means; `completed`/`succeeded` are by arrival phase,
`completed during phase`/`succeeded during phase` are by completion time):

| Policy | Phase | Samples | Max queue | Mean queue | Max active steps | Max executing Activities | Submitted | Completed (arrival) | Completed during phase | Succeeded (arrival) | Rejected | Deadline expired | Grants | Max wait (s) | Max oldest queued age (s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fair` | steady | 135 | 2 | 0.415 | 7 | 7 | 36 | 36 | 19 | 36 | 0 | 0 | 72 | 52.460 | 8.498 |
| `fair` | burst | 84 | 32 | 21.512 | 8 | 8 | 180 | 180 | 76 | 115 | 65 | 0 | 237 | 58.764 | 13.201 |
| `fair` | recovery | 115 | 32 | 31.070 | 8 | 8 | 24 | 24 | 31 | 13 | 11 | 0 | 26 | 54.080 | 30.738 |
| `fair` | drain | 468 | 30 | 11.888 | 8 | 8 | 0 | 0 | 114 | 0 | 0 | 0 | 0 | 0.000 | 57.876 |
| `fifo` | steady | 136 | 2 | 0.402 | 7 | 7 | 36 | 36 | 19 | 36 | 0 | 0 | 72 | 51.979 | 8.468 |
| `fifo` | burst | 85 | 32 | 21.583 | 8 | 8 | 180 | 180 | 75 | 113 | 67 | 0 | 240 | 58.373 | 13.503 |
| `fifo` | recovery | 114 | 32 | 31.079 | 8 | 8 | 24 | 24 | 32 | 13 | 11 | 0 | 26 | 53.710 | 30.692 |
| `fifo` | drain | 493 | 31 | 12.566 | 8 | 8 | 0 | 0 | 114 | 0 | 0 | 0 | 0 | 0.000 | 57.912 |

Notes:
- Steady (0–24s): queue 0–2, active steps 4–7, executing Activities 4–7 (below
  the 8-slot capacity); 36 submitted, 36 completed, 19 completed during the
  steady phase.
- Burst (24–39s): queue rises to the 32-request queue limit; active steps 8;
  executing Activities 8; 180 submitted, 65 rejected (fair) / 67 (FIFO), 76/75
  completed during the burst.
- Recovery (39–59s): queue stays ~31 (the burst backlog), active steps 8; 24
  submitted, 11 rejected in both policies, 31/32 completed during recovery.
- Drain (59s+): no arrivals; queue drains from ~30 to 0; active steps drop from
  8 to 1–2; 114 completed during the drain in both policies.
- The system limits workload at `TOTAL_LIMIT=8` active permits and
  `QUEUE_LIMIT=32` pending requests, and recovers by draining the queue after
  the burst.

Representative time series (seed 20261223; samples every ~5–10s from
`scheduler-samples.jsonl`):

**Fair (seed 20261223)**

| t (s) | Phase | Queue | Active steps (permits) | Executing Activities |
| ---: | --- | ---: | ---: | ---: |
| 1.0 | steady | 0 | 1 | 1 |
| 11.3 | steady | 1 | 3 | 3 |
| 21.6 | steady | 0 | 7 | 7 |
| 26.9 | burst | 9 | 8 | 6 |
| 37.4 | burst | 31 | 8 | 7 |
| 48.0 | recovery | 32 | 8 | 7 |
| 58.4 | recovery | 30 | 8 | 8 |
| 68.9 | drain | 21 | 8 | 8 |
| 79.3 | drain | 15 | 5 | 5 |
| 89.6 | drain | 12 | 4 | 4 |
| 99.9 | drain | 9 | 3 | 3 |
| 110.2 | drain | 7 | 2 | 2 |
| 120.6 | drain | 2 | 2 | 2 |
| 125.7 | drain | 0 | 1 | 1 |

**FIFO (seed 20261223)**

| t (s) | Phase | Queue | Active steps (permits) | Executing Activities |
| ---: | --- | ---: | ---: | ---: |
| 1.0 | steady | 0 | 1 | 1 |
| 11.4 | steady | 1 | 3 | 3 |
| 21.7 | steady | 0 | 7 | 7 |
| 27.0 | burst | 10 | 8 | 6 |
| 37.7 | burst | 31 | 8 | 6 |
| 48.2 | recovery | 32 | 8 | 8 |
| 58.7 | recovery | 29 | 8 | 8 |
| 69.1 | drain | 24 | 8 | 8 |
| 79.7 | drain | 17 | 6 | 5 |
| 90.0 | drain | 13 | 4 | 4 |
| 100.3 | drain | 13 | 2 | 2 |
| 110.7 | drain | 11 | 2 | 2 |
| 121.0 | drain | 9 | 2 | 2 |
| 131.3 | drain | 3 | 2 | 2 |
| 141.7 | drain | 0 | 1 | 1 |



### 5.7 Rejected jobs and deadline-expired jobs

| Policy | Rejected jobs | Rejected at step 0 | Rejected later | Rejected by user | Deadline expired | Deadline expired by user |
| --- | ---: | ---: | ---: | --- | ---: | --- |
| `fair` | 76 | 69 | 7 | heavy 29, a 19, c 15, b 13 | 0 | none |
| `fifo` | 78 | 64 | 14 | heavy 26, a 19, b 18, c 15 | 0 | none |

The queue limit (32 pending permit requests) is the overload bound; overflow is
rejected with `FAILED` / `admission_rejected:queue_full` and
`admission_state=REJECTED`. The rejected jobs are the cost of bounding accepted
work. The rejection counts are similar across policies (76 vs 78) because
admission is FIFO by arrival in both policies; the fair policy changes grant
order, not admission. No job's deadline expired in this run (deadline 120s; the
max queue wait was 58.8s). The automated tests cover deadline expiry while
queued; the experiment's deadline is generous so the overload cost is the
admission rejections.

### 5.8 Share of processed work by user

| Policy | User | Submitted share | Grants share | Succeeded share | Permit-held share | Activity-execution share |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `fair` | `tenant-heavy` | 0.400 | 0.409 | 0.409 | 0.409 | 0.412 |
| `fair` | `tenant-a` | 0.2125 | 0.194 | 0.195 | 0.189 | 0.187 |
| `fair` | `tenant-b` | 0.200 | 0.215 | 0.213 | 0.226 | 0.225 |
| `fair` | `tenant-c` | 0.1875 | 0.182 | 0.183 | 0.177 | 0.175 |
| `fifo` | `tenant-heavy` | 0.400 | 0.420 | 0.432 | 0.412 | 0.416 |
| `fifo` | `tenant-a` | 0.2125 | 0.201 | 0.198 | 0.196 | 0.194 |
| `fifo` | `tenant-b` | 0.200 | 0.195 | 0.185 | 0.200 | 0.198 |
| `fifo` | `tenant-c` | 0.1875 | 0.183 | 0.185 | 0.192 | 0.191 |

The heavy tenant submits 40% of jobs and receives 40.9% of grants/succeeded
work under fair vs 42.0%/43.2% under FIFO; the fair policy slightly reduces the
heavy tenant's share. The light tenants' shares are close to their submission
shares in both policies (the per-user limit caps all tenants equally). The
share of processed work is close to the submission share because the heavy
tenant's queue is always non-empty and the per-user limit is the dominant
constraint; the fair policy's round-robin effect is modest in this workload.

### 5.9 Job start/completion, duration, status/reason, attempts, publications, duplicates

| Policy | Statuses (3 runs) | Terminal reasons | Completion duration p50 / p95 (s) [n] | Workflow duration p50 / p95 (s) [n] | Attempts (decide / tool / save / publish) | Publication rows | Duplicate logical publications | Duplicate commits |
| --- | --- | --- | ---: | ---: | --- | ---: | ---: | ---: |
| `fair` | SUCCEEDED 164, FAILED 76 | none 164, `admission_rejected:queue_full` 76 | 25.367 / 96.897 [240] | 25.342 / 96.830 [240] | 335 / 171 / 164 / 164 | 164 | 0 | 0 |
| `fifo` | SUCCEEDED 162, FAILED 78 | none 162, `admission_rejected:queue_full` 78 | 24.065 / 102.506 [240] | 24.002 / 102.450 [240] | 338 / 176 / 162 / 162 | 162 | 0 | 0 |

Notes:
- Completion duration = `completed_at_utc - submitted_at_utc` (submission to
  `job_finished` Workflow log); workflow duration = `job_finished_at_utc -
  job_started_at_utc`. The two are close because the job Workflow starts almost
  immediately after submission; the queue wait is for the permit, not the
  Workflow start.
- The fair policy's completion p95 is lower (96.9s vs 102.5s) while its p50 is
  slightly higher (25.4s vs 24.1s); the fair policy reduces the tail at the cost
  of a slightly higher median.
- Attempts: `decide_next_action` 335/338, `execute_tool` 171/176,
  `save_final_report` 164/162, `publish_report` 164/162. The extra
  `decide_next_action`/`execute_tool` attempts beyond 2 per succeeded job come
  from the rejected-later jobs (which ran step 0 before their step 1 permit was
  rejected). No Activity was retried due to a failure; all attempts are first
  attempts.
- Event counts: 0 approval events submitted/accepted/duplicate/late/invalid
  (this experiment does not use approval waits; the approval-wait slot release
  is covered by the automated tests).
- Publication: one row and one artifact per succeeded job; 0 duplicate logical
  publications (SQLite primary key) and 0 duplicate commits (`duplicate=True`).
- Per-job timestamps, durations, statuses, attempts and publication counts are
  in `part3-jobs.csv` and `raw/<run_id>/run.json`.

### 5.10 Token usage and monetary cost

Token usage: `not applicable (simulated)`. Monetary cost: `not reported
(pricing unknown)`. No real model was used; no token usage or cost is
estimated.



## 6. Trade-offs

- **Throughput.** Both policies use the same 8 slots, 2-per-user limit,
  32-request queue, task queue, Worker and job stream. The pooled succeeded
  throughput is 0.393 jobs/s (fair) vs 0.376 jobs/s (FIFO) in this sample (~4%
  difference, within run-to-run variation). The throughput is limited by the 8
  slots and the 1s/10s step durations, not by the ordering policy.
- **Latency.** The fair policy reduces some light-tenant tail waiting times
  (e.g. `tenant-c` long p95 18.5s vs 22.9s; `tenant-a` long p95 15.8s vs
  17.2s) and the overall completion p95 (96.9s vs 102.5s), at the cost of a
  slightly higher heavy-tenant tail in some cells and a slightly higher
  completion p50 (25.4s vs 24.1s). The per-user limit is the dominant isolation
  mechanism; the fair round-robin's effect is modest in this workload because
  the heavy tenant's queue is always non-empty and the light tenants' queues
  are often empty or at their per-user limit.
- **Priorities.** `JobInput.priority` is carried but not interpreted; all jobs
  are equal priority. No weights or aging are implemented; because priority is
  not used for ordering, no aging is needed. If priorities were used, aging
  would be required to prevent starvation.
- **User isolation.** `PER_USER_LIMIT=2` caps each tenant at 2 of the 8 slots
  in both policies. The fair policy gives each tenant with queued work a turn
  per round (skipping tenants at their per-user limit), so a heavy tenant
  cannot indefinitely displace other tenants' queued work; the FIFO policy
  serves the oldest eligible request and keeps the per-user limit (controlled
  comparison). The heavy tenant's share of processed work is 40.9% (fair) vs
  42.0% (FIFO) of grants, close to its 40% submission share; the light tenants'
  shares are 18.2–21.5% (fair) vs 18.3–20.1% (FIFO).
- **Overload cost.** The queue limit rejects overflow (76 fair / 78 FIFO jobs,
  ~32% of the 240 submitted jobs per policy) with
  `admission_rejected:queue_full`; no job's deadline expired (120s deadline,
  max queue wait 58.8s). The rejection counts are similar across policies
  because admission is FIFO by arrival in both.
- **Step-boundary scheduling.** A long step holds its slot for ~10s; short jobs
  can wait behind long steps at step boundaries. The scheduler does not preempt
  a running step. The waiting-time distributions show that short jobs do not
  have systematically lower waiting times than long jobs of the same tenant
  (e.g. fair `tenant-heavy` short p95 56.2s vs long 54.2s), because the queue
  wait is dominated by the backlog and the per-user limit, not by the job's own
  step duration.



## 7. Limitations and guarantee boundaries

- **Simulated measurements.** All measurements use deterministic simulated
  Activities; no real LLM/API call is made and no token usage or cost is
  measured. Token usage is `not applicable (simulated)`; monetary cost is `not
  reported (pricing unknown)`.
- **Active steps vs executing Activities.** `active_steps` = granted/active
  permits (`active_total`), the scheduler's capacity tokens; it is not a count
  of physically executing Activities. `executing_activities` is measured
  separately from the Activity event log. In this run `max_executing_activities`
  was 8 (equal to `max_active_total`), and the per-sample executing count was
  normally ≤ active steps. A cancelled or deadline-expired step's Activity may
  still run briefly after its permit is released (the SDK default
  `TRY_CANCEL`); the scheduler's `active_total` is a capacity token, not a
  strict count of executing Activities.
- **Step-boundary scheduling.** A running step is not forcibly interrupted; a
  long step holds its slot for its whole duration. Short jobs can wait behind
  long steps at step boundaries. The scheduler only controls when the next step
  starts.
- **Per-user limit in FIFO.** `PER_USER_LIMIT=2` is kept in FIFO mode
  (controlled comparison with the same resources); no
  FIFO-without-per-user-limit variant is implemented.
- **No weights/aging; priority not interpreted.** The fair policy is
  equal-priority round-robin across tenants, FIFO within a tenant.
  `JobInput.priority` is carried but not interpreted; no aging is implemented.
- **Temporal native Fairness not used.** No `Priority(fairness_key=...)` is set
  on `start_workflow`; no `matching.enableFairness=true` server flag is
  required; no negative control is applicable. The scheduler's `fair`/`fifo`
  policies are the scheduling mechanism.
- **Queue limit scope.** `QUEUE_LIMIT=32` counts pending permit requests only;
  `WAITING_EVENT` jobs hold no permit and are not queued. The number of
  nonterminal jobs can exceed `TOTAL_LIMIT + QUEUE_LIMIT`.
- **Deadline.** The experiment uses a 120s deadline; no job's deadline expired.
  The automated tests cover deadline expiry while queued and while running.
- **Job IDs.** The logical stream (tenant, class, arrival offset, question) is
  identical for the fair and FIFO runs of a given seed; the job IDs are
  run-specific (the idempotency key includes the run ID) so a closed Workflow
  ID is not reused across runs.
- **Run-to-run variation.** The stream is deterministic from the seed, but
  wall-clock scheduling, Worker dispatch and Temporal timing are not
  deterministic; the 3 runs per policy show the variation (e.g. fair succeeded
  53–56, FIFO 51–56).
- **Scheduler Continue-As-New.** The scheduler history length was 607–812
  events; no Continue-As-New occurred in these runs (threshold 2000 events /
  1MB). The automated tests cover Continue-As-New state preservation.
- **Dev server persistence.** The local dev server's default persistence is not
  durable across a Temporal Server restart; production requires durable
  Temporal Server persistence.
- **Storage.** The experiment uses isolated temporary storage per run; the
  repository's `reports/` and `data/` are not used as scratch space.
- **Guarantee boundaries.** The scheduler enforces `TOTAL_LIMIT`/`PER_USER_LIMIT`
  on granted/active permits; permits are not auto-released on a timer; a
  hard-terminated Workflow's permit is held until an operator
  `force_release_permit` with attestation/evidence (exceptional recovery).
  Exactly-once Activity execution is not claimed; the publication idempotency
  key prevents duplicate logical publications in the tested SQLite sink. No
  HTTP API is provided.



## 8. Report answers (assignment)

- **Where is job state stored?** Job orchestration state (`JobInput`,
  `JobState`, `agent_state`, `completed_steps`, Activity inputs/results,
  approval events, terminal `JobResult`) is in Temporal Workflow history and is
  rebuilt by replay. Scheduler state (active permits, ordered queue,
  `next_enqueue_sequence`, per-job high-water marks, counters, policy state,
  job↔permit maps) is in the scheduler Workflow history and is rebuilt by
  replay/Continue-As-New. External artifacts: drafts/final reports in
  `REPORTS_DIR`, publication rows in `PUBLICATIONS_DB` (SQLite, primary key
  `idempotency_key`), publication artifacts in `PUBLICATIONS_DIR`, corpus in
  `data/`. The experiment uses isolated temporary storage.
- **What happens if a failure occurs between a state update and publication of
  the next event?** The Workflow's state is not a separate database write; it
  is the deterministic result of replaying the Workflow history. A state update
  (e.g. appending a `StepRecord`, setting `status`/`admission_state`) is an
  in-memory mutation re-derived on replay. The next event (scheduling an
  Activity, sending a signal, creating a timer) is a Workflow command recorded
  atomically with the Workflow task completion. If a Worker fails before the
  Workflow task completes, the task is retried and the Workflow replays from
  history, re-issuing the same commands; if it fails after the task completes,
  the commands are durable (the Activity task is in the task queue, the signal
  is delivered, the timer is set). For the scheduler, signal handlers mutate
  state and append acks to the in-memory outbox; if a Worker fails before the
  ack signal is recorded, replay re-runs the handler, rebuilds the outbox and
  re-sends the ack; the job's `permit_ack` handler is idempotent. For external
  side effects, the Activity is at-least-once and the publication idempotency
  key prevents duplicate logical publications.
- **Which operations may be repeated, and how do you limit the consequences of
  retries?** LLM/tool Activities (`decide_next_action`, `execute_tool`) may be
  repeated; they are compute/read-only (the BM25 cache write is idempotent).
  Repeated LLM calls may cost tokens and return a different decision; the
  Workflow uses the first completed result recorded in history.
  `save_draft`/`save_final_report` are idempotent atomic overwrites of the same
  path with identical content. `publish_report` is idempotent via the SQLite
  primary key `idempotency_key`; a retry returns the existing row with
  `duplicate=True` and the same `publication_id`. Permit requests/releases are
  idempotent via per-job high-water marks and stored acks; duplicate requests
  return the same ack; duplicate releases are ignored (no double-decrement).
  `create_job` is idempotent via the deterministic Workflow ID and
  `USE_EXISTING`/`REJECT_DUPLICATE` + memo fingerprint; a retry with the same
  tenant/key returns the same job; a conflicting payload is rejected.
  `submit_event` is idempotent via `event_id` dedup. Retry consequences are
  limited by bounded attempts, exponential backoff, non-retryable error types,
  deadline-capped timeouts and the idempotency mechanisms above.
- **How do you resolve races between cancellation, deadline expiry and
  completion?** `resolve_race_outcome` encodes the precedence `CANCELLED` >
  `TIMED_OUT` > `FAILED` > `SUCCEEDED`; Temporal history order is the
  tie-breaker. It is applied at the start of `run()`, at the top of every loop
  iteration, after `wait_condition` resumes after an approval wait, and after
  `publish_report` returns. An admission rejection is a `FAILED` outcome, but a
  cancel or deadline observed at the same time outranks it. Terminal states are
  immutable.


- **What ensures fairness, and what happens during sustained overload?**
  Fairness: the scheduler's equal-priority round-robin across tenants with
  queued work, skipping tenants at `PER_USER_LIMIT`, FIFO within a tenant; no
  weights/aging; priority is carried but not interpreted. A heavy tenant gets
  at most one grant per round while it has queued work and is below its
  per-user limit; light tenants are not starved. FIFO comparison keeps the
  per-user limit and serves the oldest eligible request. Sustained overload:
  the queue limit (32 pending permit requests) bounds accepted work; overflow
  is rejected with `admission_rejected:queue_full` (`FAILED`,
  `admission_state=REJECTED`); deferred jobs stay `RUNNING` with
  `admission_state=QUEUED` and keep their deadline (queue time counts) and
  cancellability; the scheduler never exceeds `TOTAL_LIMIT`/`PER_USER_LIMIT`;
  jobs whose deadline expires while queued end `TIMED_OUT`/`deadline_expired`
  and release their queued request. The system does not silently drop or block
  forever. The load experiment measures the rejection/deadline cost.
- **Which guarantees come from Temporal and which are implemented in
  application code?** Temporal: durable Workflow history/replay, durable
  timers, `wait_condition`, updates/signals/queries, Workflow cancellation,
  cross-Workflow signals via external handles, Activity dispatch and retry
  scheduling, Worker concurrency options, Workflow ID policies
  (`USE_EXISTING`/`REJECT_DUPLICATE`), Continue-As-New, at-least-once Activity
  execution. Application code: the concurrency model (total/per-user limits,
  queue limit, admission), the scheduler Workflow's state machine and
  fair/FIFO policies, the permit protocol and idempotency (high-water marks),
  release on every exit path, approval-wait slot release, step-boundary
  scheduling, the state model and transitions, deadline checks, cancellation
  boundaries, the race-resolution rule, event deduplication, idempotent
  publication (SQLite key), deterministic job creation (Workflow ID + memo
  fingerprint), structured logs, metrics/query and the experiment.
- **What happens if the CLI crashes after submission, and how does the
  scheduler recover or continue as new?** `create_job` is the durable
  submission point: the CLI calls `start_workflow` with a deterministic
  Workflow ID and `USE_EXISTING`/`REJECT_DUPLICATE`; once the Workflow is
  started, the job is durable in Temporal history and runs independently of the
  CLI. If the CLI crashes after `start_workflow` returns (or before it prints
  the job ID), the job continues; a retry of `create` with the same tenant/key
  returns the same job (memo fingerprint and original timestamps) and creates
  no duplicate. If the CLI crashes before `start_workflow` is accepted, no job
  exists; a retry creates it. The scheduler is a separate long-running
  Workflow; it recovers by replay from its history and continues as new with
  the full `SchedulerState` snapshot (config, active permits, ordered queue,
  `next_enqueue_sequence`, `job_high_water`/`job_state`, counters, policy
  state, job↔permit maps) when the history thresholds are reached, at the
  `workflow.all_handlers_finished()` safe point. The Workflow ID stays the
  same, so external handles and `get_scheduler_state` queries keep working.
  The job Workflow re-sends permit requests/releases on replay; the scheduler
  dedups them via per-job high-water marks.



## 9. Reproduction commands and final checks

```bash
# Part 3 load experiment against the already-running Temporal Server
# (TEMPORAL_ADDRESS or --address; default localhost:7233). It does not start
# another server; it uses one Activity Worker process (worker_process.py
# --role activity) with max_concurrent_activities >= total_limit and an
# in-process Workflow Worker for the scheduler and job Workflows. It writes
# docs/measurements/part3-runs.json, part3-runs.csv, part3-waiting.csv,
# part3-share.csv, part3-phases.csv, part3-jobs.csv and raw/<run_id>/ files.
uv run --locked python tests/temporal/part3_experiment.py \
  --output-dir docs/measurements

# Optional explicit address / isolated work directory / run id / repetitions:
uv run --locked python tests/temporal/part3_experiment.py \
  --address localhost:7233 --work-dir C:\temp\part3-experiment \
  --output-dir docs/measurements --run-id part3-local --repetitions 3

# Run one seed/policy at a time (merges into part3-runs.json):
uv run --locked python tests/temporal/part3_experiment.py \
  --output-dir docs/measurements --seeds 20261223 --policies fair

# Part 3 automated suite (ephemeral WorkflowEnvironment, no model/API key)
uv run --locked pytest tests/temporal/test_part3_concurrency.py -q
uv run --locked pytest tests/temporal/test_part3_fair_scheduling.py -q
uv run --locked pytest tests/temporal/test_part3_stage4.py -q

# Full suite and lint
uv run --locked pytest -q
uv run --locked ruff check src tests
```

Final-check evidence (recorded after the experiment):
- Part 3 experiment: exit code 0; all 6 runs × 12 assertions passed (72/72);
  0 duplicate logical publications; 0 duplicate publication commits.
- Full test suite: `uv run --locked pytest -q` → `249 passed in 241.91s
  (0:04:01)` (includes the Part 1/2 and Part 3 suites).
- Lint: `uv run --locked ruff check src tests` → `All checks passed!`.
- Secret check: the configured `LLM_API_KEY` remains in `.env`/environment; the
  simulated experiment makes no model call; a scan of 58 generated Part 3 files
  (this report, the README, `part3_experiment.py`, `fault_harness.py` and the
  `docs/measurements/part3-*` / `raw/part3-*` files) found 0 occurrences of the
  configured key value.
- Temporal Fairness: not used; no `matching.enableFairness=true` flag; no
  negative control applicable; documented in the README and this report.
- Measurement points: this report states the exact measurement points and that
  active steps = granted/active permits, not executing Activities.

