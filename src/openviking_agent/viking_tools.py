"""The OpenViking text tools the agent can call.

The toolset is assembled here so :mod:`openviking_agent.agent` has a single
import point:

* ``keyword_search`` -- client-side BM25 recall
  (:mod:`openviking_agent.keyword_search`).
* ``viking_grep`` -- OpenViking's own grep, taken unchanged from
  ``langchain_openviking.create_openviking_tools``.
* ``browse`` -- a compact directory listing over ``client.ls``. The library's
  ``viking_browse`` renders eight JSON fields per entry (``mode``, ``modTime``,
  ``access``, ...), which buries the URIs the model actually needs.
* ``read_file`` -- a thin paging wrapper over ``client.read``. The library's
  ``viking_read`` truncates at ``max_chars`` with no way to continue, and 139 of
  the 609 corpus articles are longer than 12k characters, so the agent needs an
  ``offset`` to page through them.
* ``read_summary`` -- the L0/L1 summary from the repo-root ``tools.py``, wrapped
  so it also accepts the file URIs ``keyword_search`` returns.

Every tool returns plain text: failures are reported as text so the model can
recover instead of aborting the run.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Annotated

from dotenv import load_dotenv
from langchain_core.tools import BaseTool, tool
from langchain_openviking import create_openviking_tools
from openviking_sdk import SyncHTTPClient
from openviking_sdk.errors import OpenVikingError
from pydantic import Field

from .keyword_search import keyword_search

# ``tools.py`` lives at the repo root, outside the package, so make it importable
# regardless of the working directory the CLI is started from.
_REPO_ROOT = Path(__file__).resolve().parents[2]
if (_REPO_ROOT / "tools.py").is_file() and str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from tools import make_client
from tools import read_summary as read_summary_text

# The library tools below build their client lazily from the environment.
load_dotenv()

DEFAULT_SCOPE = "viking://resources/multihoprag"
DEFAULT_READ_LINES = 200
DEFAULT_READ_CHARS = 12_000
DEFAULT_BROWSE_LIMIT = 50

_client: SyncHTTPClient | None = None


def get_client() -> SyncHTTPClient:
    """Return the process-wide OpenViking client, creating it on first use."""
    global _client
    if _client is None:
        _client = make_client()
    return _client


def close_client() -> None:
    """Close the shared client, if one was created."""
    global _client
    if _client is not None:
        _client.close()
        _client = None


@tool
def read_file(
    uri: Annotated[
        str,
        Field(
            description=(
                "A viking:// file URI, e.g. "
                "viking://resources/multihoprag/health/doc-0066_.../article.md"
            )
        ),
    ],
    offset: Annotated[
        int,
        Field(description="Line to start reading from (0-based)."),
    ] = 0,
    limit: Annotated[
        int,
        Field(description="Maximum number of lines to read."),
    ] = DEFAULT_READ_LINES,
) -> str:
    """Read a document's full text (L2) from OpenViking, one page at a time.

    Use this once keyword_search or viking_grep has pointed you at a document.
    Long articles are cut at 12000 characters; the reply then ends with the
    offset to pass in to continue reading. Directory URIs are not readable --
    use read_summary or browse for those.
    """
    try:
        text = get_client().read(uri, offset=offset, limit=limit)
    except OpenVikingError as exc:
        return f"OpenViking error reading {uri}: {exc}"
    except Exception as exc:  # noqa: BLE001 - surface a clear message to the model
        return f"Failed to read {uri}: {exc}"

    if not text:
        return (
            f"No content at {uri} from line {offset}. The document may be "
            "shorter than that, or the URI may be a directory (use read_summary "
            "or browse for directories)."
        )
    if len(text) > DEFAULT_READ_CHARS:
        kept = text[:DEFAULT_READ_CHARS]
        consumed = kept.count("\n")
        return (
            f"{kept}\n\n… truncated at {DEFAULT_READ_CHARS} characters; "
            f"continue with offset={offset + consumed}."
        )
    return text


@tool
def browse(
    uri: Annotated[
        str,
        Field(description="A viking:// directory URI to list."),
    ] = DEFAULT_SCOPE,
    limit: Annotated[
        int,
        Field(description="Maximum number of entries to list."),
    ] = DEFAULT_BROWSE_LIMIT,
) -> str:
    """List the children of an OpenViking directory.

    Use it to navigate the corpus: the default lists the six categories under
    viking://resources/multihoprag, and listing a category shows its documents.
    Pair it with read_summary to see what a folder or document is about.
    """
    try:
        uris = get_client().ls(uri, simple=True)
    except OpenVikingError as exc:
        return f"OpenViking error listing {uri}: {exc}"
    except Exception as exc:  # noqa: BLE001 - surface a clear message to the model
        return f"Failed to list {uri}: {exc}"

    if not uris:
        return f"{uri} is empty."
    shown = uris[: max(1, limit)]
    lines = [f"{len(uris)} entries under {uri}:", *shown]
    if len(uris) > len(shown):
        lines.append(
            f"... ({len(uris) - len(shown)} more; raise limit or use "
            "keyword_search to narrow)"
        )
    return "\n".join(lines)


@tool
def read_summary(
    uri: Annotated[
        str,
        Field(
            description=(
                "A viking:// URI: a document file URI from keyword_search "
                "(.../article.md) or a directory URI from browse."
            )
        ),
    ],
    layer: Annotated[
        str,
        Field(
            description=(
                "Which summary layer to read: 'L0' (short abstract) or 'L1' "
                "(longer overview)."
            )
        ),
    ] = "L0",
) -> str:
    """Read the OpenViking summary of a document or folder (L0 abstract / L1 overview).

    Cheap triage: an L0 abstract is ~200 characters where the full article is
    ~10,000, so read it before read_file to decide whether a document is worth
    reading. Accepts a file URI from keyword_search (.../article.md) or a
    directory URI from browse.
    """
    directory = uri.strip().rstrip("/").removesuffix("/article.md")
    try:
        text = read_summary_text(directory, layer)
    except ValueError as exc:
        return f"Invalid request: {exc}"
    except OpenVikingError as exc:
        return f"OpenViking error reading {layer} summary for {directory}: {exc}"
    except Exception as exc:  # noqa: BLE001 - surface a clear message to the model
        return f"Failed to read {layer} summary for {directory}: {exc}"

    if not text:
        return f"No {layer} summary is available for {directory}."
    return text


# OpenViking's own grep, unchanged: it already returns the matching lines with
# their URIs, which is exactly what the agent needs to pick a document to read.
viking_grep: BaseTool = {
    tool.name: tool for tool in create_openviking_tools(tool_names=["viking_grep"])
}["viking_grep"]

ALL_TOOLS: list[BaseTool] = [
    keyword_search,
    viking_grep,
    browse,
    read_summary,
    read_file,
]

__all__ = [
    "ALL_TOOLS",
    "browse",
    "close_client",
    "get_client",
    "read_file",
    "read_summary",
    "viking_grep",
]
