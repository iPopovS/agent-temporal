"""Retrieval-layer tool execution with document and tenant scope.

The Workflow never interprets ``document_ids``; it passes them through as
opaque strings. This module is the enforcement point: it applies the document
scope to keyword search and to URI-based read tools, and threads ``tenant_id``
through to the data-access layer.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from ..keyword_index import document_in_scope
from ..keyword_search import format_hits, search_documents
from ..viking_tools import ALL_TOOLS

# Tools whose ``uri`` argument addresses a single document.
_URI_SCOPED_TOOLS = frozenset({"read_file", "read_summary", "viking_grep"})


class ToolNotFoundError(LookupError):
    """Raised when the requested tool is not in the registry."""


@dataclass(frozen=True)
class AccessScope:
    """Tenant and document scope for one tool call."""

    tenant_id: str
    document_ids: tuple[str, ...] = ()

    @classmethod
    def from_input(cls, tenant_id: str, document_ids: Sequence[str]) -> AccessScope:
        return cls(tenant_id=tenant_id, document_ids=tuple(document_ids))


def get_tool_registry() -> dict[str, Any]:
    """Return the tool map; tests can monkeypatch this to inject fakes."""
    return {tool.name: tool for tool in ALL_TOOLS}


def run_tool(tool_name: str, arguments: dict[str, Any], scope: AccessScope) -> str:
    """Execute one tool under ``scope`` and return its text result."""
    registry = get_tool_registry()
    if tool_name not in registry:
        raise ToolNotFoundError(f"Unknown tool: {tool_name}")

    if tool_name == "keyword_search":
        return _keyword_search(arguments, scope)

    if tool_name in _URI_SCOPED_TOOLS:
        uri = str(arguments.get("uri", ""))
        if not document_in_scope(uri, scope.document_ids):
            return (
                f"Access denied: {uri or '<missing uri>'} is outside the job's "
                "document scope."
            )

    tool = registry[tool_name]
    text = str(tool.invoke(arguments))
    if tool_name == "browse" and scope.document_ids:
        return _filter_browse_output(text, scope)
    return text


def _filter_browse_output(text: str, scope: AccessScope) -> str:
    """Drop out-of-scope URIs from a ``browse`` listing."""
    lines = text.splitlines()
    if not lines:
        return text
    kept = [lines[0]]
    for line in lines[1:]:
        stripped = line.strip()
        if stripped.startswith("viking://") and not document_in_scope(
            stripped, scope.document_ids
        ):
            continue
        kept.append(line)
    return "\n".join(kept)


def _keyword_search(arguments: dict[str, Any], scope: AccessScope) -> str:
    query = str(arguments.get("query", ""))
    k = int(arguments.get("k", 10))
    target_uri = str(arguments.get("target_uri", ""))
    hits = search_documents(
        query,
        k=k,
        target_uri=target_uri,
        document_ids=scope.document_ids or None,
    )
    return format_hits(hits, query)


__all__ = [
    "AccessScope",
    "ToolNotFoundError",
    "get_tool_registry",
    "run_tool",
]
