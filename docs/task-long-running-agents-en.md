# Long-Running Agent Tasks and an Event-Driven Harness

## Objective

You will build an agent execution environment that manages long-running tasks, recovers from failures, responds to external events, and controls workload.

In this assignment, a **harness** is the infrastructure layer around an agent: state persistence, step execution, event delivery, retries, cancellation, scheduling, and observability. LLM response quality is not the primary focus of assessment.

## Technology Selection

You must choose **one** implementation option. System behavior requirements and acceptance criteria are the same for all options. You do not need to compare multiple stacks.

| Option | Possible implementation | What you must consider |
| --- | --- | --- |
| **FastStream** | FastStream, a message broker, and a persistent state store; for example, RabbitMQ and PostgreSQL. | You must explicitly implement state transitions, recovery, deduplication, timers, and consistency between state updates and event publication. You must configure message acknowledgments and bounded retries according to your chosen broker's semantics. |
| **Temporal** | Temporal Server, workers, Workflows, and Activities; an external result store if needed. | You must orchestrate the process in a Workflow and place LLM and tool calls in Activities. You can use external Signals or Updates, durable timers, and retry policies. You must ensure Workflow determinism and idempotent Activity side effects. |
| **Your choice** | Another workflow engine, a task queue, or a custom event-driven runtime. | You must justify your choice and explain how you provide durable state, redelivery, recovery, and workload control. |

You can use FastStream as the foundation for broker interaction, but it is not a ready-made replacement for a durable workflow engine. You must separately design state persistence and process resumption. For any stack, you must pin dependency versions and document message delivery settings.

## Application Scenario

You must implement an agent that prepares a report from a collection of documents. You may choose another scenario with an equivalent lifecycle.

Your process can follow this sequence:

1. Accept a job and register its identifier.
2. Retrieve documents through a tool and extract the required information.
3. Generate a draft report using an LLM.
4. Request human approval or wait for an external event when necessary.
5. Save the final report and register its publication in a test service.

You must include at least one step at which the agent chooses its next action: calling a tool, requesting approval, or completing the task. You must bound the number of steps and resource consumption.

You must demonstrate at least one run with a real LLM, either local or available through an API. For load experiments and reproducible failure scenarios, you may use deterministic LLM and tool simulators with configurable delays and errors. You must report real-model and simulated results separately.

## General Requirements

- You must assign each job a `job_id`, a user identifier `tenant_id`, a creation time, and a deadline. You must set priorities and limits explicitly or through documented defaults.
- You must ensure that job state and completed step results survive worker restarts.
- You must include a unique `event_id`, `job_id`, event type, and payload in each event, and describe the format and processing rules in your README.
- You must prevent a repeated creation request with the same idempotency key from creating a second logical job.
- You must expose operations for job creation, status retrieval, external event submission, and cancellation. You may use an HTTP API or a CLI; a graphical interface is not required.
- You must provide logs that correlate the job, step, attempt, and event. You must not commit secrets or API keys to the repository.

## Part 1. An Agent That Survives a Restart

### Assignment

You must implement multi-step processing with persisted progress, bounded retries, and idempotent side effects.

1. You must divide the process into steps and define which results are persisted between them.
2. You must configure timeouts, the maximum number of attempts, and delays between retries. You must distinguish transient errors from permanent errors.
3. You must implement a test external operation with an observable side effect, such as registering a report publication. You must ensure that the receiving service supports an idempotency key or an equivalent deduplication mechanism.
4. You must handle the case in which an operation has completed but its completion acknowledgment is lost.
5. You must demonstrate that a job resumes automatically after the worker recovers, without manually changing the job's state.

### Required Experiments

You must reproduce the following scenarios and verify the expected behavior:

| Scenario | Expected behavior |
| --- | --- |
| The worker is terminated between two steps. | Processing resumes after restart; steps with durably persisted results are not executed again. |
| The worker is terminated during an LLM or tool call. | After a timeout or detection of worker loss, the step resumes according to the retry policy. You must account for an uncertain external call outcome in your report. |
| An external side effect has occurred, but no acknowledgment is received. | A retry does not create a duplicate logical publication. |
| A transient error occurs repeatedly. | Bounded retries with delays are applied; once attempts are exhausted, the job reaches a terminal status with a clear explanation. |

You do not need to guarantee a single physical LLM call when a response is lost. You must distinguish repeated computation from duplicate side effects and explicitly describe the guarantees you achieved. Any exactly-once claim must be limited to the operations and system boundaries for which you have demonstrated that guarantee.

### Metrics

You must measure:

- Time from restored worker availability to resumed processing.
- Job completion time with and without a failure.
- Number of repeated LLM and tool calls.
- Number of duplicate logical side effects.
- Additional tokens consumed or calls made because of recovery; monetary cost if pricing is known.

## Part 2. An Event-Driven Job Lifecycle

### Assignment

You must add external event waiting, deadlines, and cancellation. You must ensure that waiting survives restarts and does not occupy an execution slot for an LLM or tool call.

You can use the following states: `QUEUED`, `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`, `CANCELLED`, and `TIMED_OUT`. You may use a different state model if you explicitly describe its transitions and terminal states.

You must implement:

- Draft approval or rejection through an external interface.
- Correlation of a response with a specific approval request, for example through an `approval_id`.
- Event deduplication and handling of events received in an inappropriate state.
- Deadline enforcement, including time spent in the queue and waiting for approval.
- Job cancellation while queued, running, or waiting for an event.
- A rule for resolving races between approval, cancellation, deadline expiry, and step completion.

### Required Experiments

You must reproduce the following scenarios:

1. Approval arrives on time: the job continues.
2. Approval does not arrive: the job times out at its deadline.
3. The same event is delivered more than once: no duplicate transition or publication occurs.
4. Approval arrives after cancellation or timeout: the terminal state does not change.
5. Approval, cancellation, and step completion occur almost simultaneously: the outcome follows your documented race-resolution rule.
6. The worker restarts while waiting: the wait state, deadline, and correlation are preserved.

You do not need to interrupt an external call immediately when cancellation is requested. You must describe the cancellation boundaries: when new steps stop being launched, what happens to a late result, and whether completed actions require compensation.

### Metrics

You must measure:

- Latency between event receipt and the corresponding state transition: p50 and p95.
- Number of duplicate and late events handled.
- Number of invalid state transitions and changes to terminal states.
- Time until processing actually stops after cancellation.

## Part 3. Backpressure and Fair Scheduling

### Assignment

You must add support for jobs of different durations from multiple users. You must control overload and prevent one user's jobs from being indefinitely displaced by other users' work.

1. You must limit both the total number of concurrently executing steps and concurrency per user.
2. You must set a queue limit or implement another mechanism to bound accepted work. When the limit is exceeded, you must reject or defer admission with an explicitly observable outcome.
3. You must implement a fair scheduling policy, such as round-robin across users or weighted fair scheduling. If you use priorities, you must provide protection against starvation, for example through aging.
4. You must compare your policy with a shared FIFO queue using the same resources and the same incoming job stream.
5. You must ensure that jobs waiting only for external approval do not occupy execution slots.

You may schedule at step boundaries without forcibly interrupting a running step. In your report, you must explain the resulting limitations on waiting time for short jobs.

### Load Experiment

You must use at least three users and two job classes. For example, you can simulate short steps lasting approximately 1 second and long steps lasting approximately 10 seconds.

You must run three phases: steady load below processing capacity, a burst above capacity, and recovery after the burst. You must configure one user to submit substantially more jobs than the others.

For each policy, you must perform at least three runs with identical parameters and recorded random seeds. You must choose a workload large enough to collect sufficient completed jobs for each class and user to calculate distributions. You must report the absolute number of observations alongside p95.

### Metrics

You must collect and explain the following metrics:

| Metric | What it shows |
| --- | --- |
| p50/p95 waiting time by user and job class | How scheduling affects different groups of jobs. |
| Maximum waiting time and age of the oldest queued job | Whether there are signs of starvation. |
| Completed jobs per second | Processing throughput. |
| Queue length and active steps over time | How the system limits workload and recovers. |
| Rejected jobs and jobs whose deadlines have expired | The cost of your chosen overload policy. |
| Share of processed work by user | Whether resource allocation matches the configured quotas or weights. |

Fair scheduling does not have to improve every metric. You must explain the trade-offs between throughput, latency, priorities, and user isolation.

## Deliverables

You must submit:

1. Source code with pinned dependencies and infrastructure configuration.
2. A README explaining your stack choice, component architecture, state model, and setup instructions.
3. Commands or scripts to reproduce failures, duplicate event delivery, and load.
4. Automated checks for key guarantees: idempotency, recovery, terminal states, cancellation, and concurrency limits.
5. A report containing environment details, raw measurements, tables or charts, and an explanation of the results.

You must include everything in a Git repository. In your report, you must also answer:

- Where is job state stored?
- What happens if a failure occurs between a state update and publication of the next event?
- Which operations may be repeated, and how do you limit the consequences of retries?
- How do you resolve races between cancellation, deadline expiry, and completion?
- What ensures fairness, and what happens during sustained overload?
- Which guarantees come from your chosen infrastructure, and which do you implement in application code?

## Acceptance and Grading Criteria

| Area | Points | Criterion |
| --- | ---: | --- |
| Recovery and idempotency | 30 | You reproduce failures, demonstrate job resumption, and ensure that redelivery does not duplicate a logical publication. |
| Event-driven lifecycle | 25 | You demonstrate external events, deadlines, cancellation, duplicate handling, and the documented race-resolution rules. |
| Backpressure and scheduling | 25 | You bound resource use and admission, implement a fair policy, and compare it with FIFO. |
| Reproducibility and analysis | 20 | You provide working setup instructions, reproducible scenarios, and measurements that support your conclusions and stated limitations. |
| **Total** | **100** | |

## Useful Links

You may refer to the following documentation:

- [FastStream: message acknowledgments and broker-specific behavior](https://faststream.ag2.ai/latest/getting-started/acknowledgement/).
- [FastStream: RabbitMQ message acknowledgments](https://faststream.ag2.ai/latest/rabbit/ack/).
- [Temporal: Workflows and recovery through event history](https://docs.temporal.io/workflows).
- [Temporal: Workflow determinism](https://docs.temporal.io/workflow-definition).
- [Temporal: AI application examples](https://docs.temporal.io/ai/cookbook).
