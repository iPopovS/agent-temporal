# OpenViking quick reference

OpenViking is an **HTTP context-filesystem service**. Python talks to it via the installed `openviking-sdk`; it is **not** a local filesystem. Resources are addressed with `viking://` URIs, not Windows paths.

## Connection

```python
import os
from dotenv import load_dotenv            # optional: loads .env
load_dotenv()

from openviking_sdk import SyncHTTPClient
from openviking_sdk.errors import OpenVikingError

client = SyncHTTPClient(
    url=os.getenv("OPENVIKING_URL"),       # e.g. http://localhost:1933
    api_key=os.getenv("OPENVIKING_API_KEY"),  # None if auth disabled
)
client.initialize()
try:
    ...                                    # do work
finally:
    client.close()
```

- The client **auto-resolves** these from env if you pass nothing: `OPENVIKING_URL`, `OPENVIKING_API_KEY` (plus `OPENVIKING_ACCOUNT`, `OPENVIKING_USER`, `OPENVIKING_TIMEOUT`). A repo-root `.env` is provided and git-ignored.
- Async variant: `AsyncHTTPClient` (same methods, `await`). Errors are subclasses of `OpenVikingError` (`ConflictError`, `AbortedError`, `ResourceExhaustedError`, `UnimplementedError`).

## URIs

`viking://` tree; root children are `viking://agent`, `viking://resources`, `viking://system`, `viking://user`.
This project's data lives at **`viking://resources/multihoprag/`** → `<category>/<dir_name>` (categories: business, entertainment, health, science, sports, technology).

## Context layers (per *directory*)

| Layer | File | Meaning | SDK call |
|---|---|---|---|
| **L0** | `.abstract.md` | short abstract | `client.abstract(uri)` → `str` |
| **L1** | `.overview.md` | longer overview + navigation | `client.overview(uri)` → `str` |
| **L2** | document body | full file content | `client.read(uri, offset=0, limit=-1)` → `str` |

Summaries exist on **directories**, not guaranteed on every leaf document; a layer may be absent (empty string).

## Common SDK methods (`SyncHTTPClient`)

```python
client.ls(uri, simple=False, recursive=False, output="original")  # list children
client.abstract(uri)                 # L0 summary
client.overview(uri)                 # L1 summary
client.read(uri, offset=0, limit=-1) # L2 file content
client.find(query=..., target_uri=...)                 # vector retrieval
client.search(query=..., search_type="keywords", mode="list", target_uri=..., limit=10)  # BM25 keyword
client.grep(uri=..., pattern=...)    # Rust-regex content match (no lookarounds/backrefs)
```

`find()` is semantic; `search(search_type="keywords")` is BM25 (needs a full-text index on the backend); `grep()` is literal/regex over file contents. `ls`/`tree`/`search` can be paginated (`has_more`) — a capped result is not exhaustive. `read()` is for **files**, not directory URIs.

## Existing helper: `tools.py`

Repo-root `tools.py` already wraps the summary reads:

- `read_summary(uri, layer="L0", *, client=None)` — layer is `L0`/`abstract`/`0` or `L1`/`overview`/`1`.
- `make_client()` — client from env.
- `read_directory_summary` — a LangChain `@tool` (use for the agent).
- CLI: `python tools.py <viking://uri> [L0|L1]`

Docs: https://docs.openviking.ai/llms.txt
