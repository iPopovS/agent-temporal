# openviking-agent

Agentic RAG over the OpenViking document corpus (MultiHopRAG), built with
LangGraph.

## Setup

`.env` in the repo root:

```
OPENVIKING_URL=http://localhost:1933
OPENVIKING_API_KEY=

LLM_URL={BASE_URL}
LLM_API_KEY={API_KEY}
MODEL={MODEL}
```

## Run

```bash
uv run openviking-agent "Who is the individual associated with the cryptocurrency industry facing a criminal trial?"
```

The answer goes to **stdout**. The run trace goes to **stderr** and to
`traces/trace-YYYYmmdd-HHMMSS.txt` (change the location with `--trace-dir`); it
records the request, every tool call with its arguments, every tool result and
the final answer.

## Tools

| Tool | Source | Purpose |
| --- | --- | --- |
| `keyword_search` | `openviking_agent.keyword_search` | client-side BM25 recall over the corpus |
| `viking_grep` | `langchain_openviking` | regex/literal search inside a document or subtree |
| `browse` | `openviking_agent.viking_tools` | compact listing of a folder's children |
| `read_summary` | `tools.py` (wrapped) | L0 abstract / L1 overview of a document or folder |
| `read_file` | `openviking_agent.viking_tools` | read a document's text, paged by line |

Keyword search is also available standalone:

```bash
python -m openviking_agent.keyword_search "ozempic stomach paralysis" -k 5
```

## Temporal structured logs and traces

The Temporal worker and starter emit JSON-line structured logs to stderr. Each
record has a stable schema: `timestamp`, `level`, `event`, `message`, `job_id`,
`tenant_id`, `workflow_id`, `workflow_run_id`, `workflow_type`, `step_number`,
`activity_name`, `activity_id`, `attempt`, `tool_name`, `event_id`,
`event_type`, `approval_id`, `decision`, `accepted`, `reason`, `status`,
`outcome`, `publication_id`, `duplicate`, `error`, and `details`.

The worker also writes one JSONL trace per job to
`traces/temporal/{job_id}.jsonl` (override the base directory with
`TEMPORAL_TRACE_DIR`). The starter writes to the same location when
`TEMPORAL_TRACE_DIR` is set.

Mapping to the CLI text trace (`traces/trace-*.txt`):

| CLI trace | Temporal structured log |
| --- | --- |
| `[request]` | `workflow_started` (`details.question_length`) |
| `[step N \| agent]` | `decision_action` (`step_number`, `decision`) |
| `[step N \| call <tool>]` | `tool_step_started` (`step_number`, `tool_name`, `details.arguments`) |
| `[step N \| result <tool>]` | `tool_step_finished` (`step_number`, `tool_name`, `details.result_preview`) |
| `[answer]` | `workflow_finished` (`outcome`, `details.report_uri`) |

Workflow logs use `workflow.logger`, which is replay-aware and skips records
during history replay. Activity logs use `activity.logger`; retries are
distinguished by `attempt`. Sensitive keys (API keys, tokens, secrets,
passwords) are redacted and large values are truncated to 500 characters.

