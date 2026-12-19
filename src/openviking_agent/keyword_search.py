"""LangChain ``keyword_search`` tool backed by the client-side BM25 index.

The tool is the agent's recall step: it ranks documents by BM25, returns their
``viking://`` URIs plus a short snippet, and leaves reading, grepping and
summarising to the other tools.

Run it standalone for manual checks::

    python -m openviking_agent.keyword_search "ozempic stomach paralysis" -k 5
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from typing import Annotated

from langchain_core.tools import tool
from pydantic import Field

from .keyword_index import Hit, get_index


def search_documents(
    query: str,
    k: int = 10,
    target_uri: str = "",
    min_score: float | None = None,
    *,
    document_ids: Sequence[str] | None = None,
    corpus_root: str | None = None,
    rebuild: bool = False,
) -> list[Hit]:
    """Run BM25 over the local corpus and return document-level hits."""
    index = get_index(corpus_root, rebuild=rebuild)
    return index.search(
        query,
        k=k,
        target_uri=target_uri,
        min_score=min_score,
        document_ids=document_ids,
    )


def format_hits(hits: list[Hit], query: str) -> str:
    """Render hits as compact, URI-first text for the model."""
    if not hits:
        return (
            f"No BM25 matches for {query!r}. Try broader or fewer terms, "
            "or relax target_uri."
        )
    lines: list[str] = []
    for rank, hit in enumerate(hits, 1):
        label = f", {hit.category}" if hit.category else ""
        lines.append(f"{rank}. {hit.uri}  (score {hit.score:.2f}{label})")
        if hit.title:
            lines.append(f"   title: {hit.title}")
        lines.append(f'   snippet: "{hit.snippet}"')
    return "\n".join(lines)


@tool
def keyword_search(
    query: Annotated[
        str,
        Field(
            description="Space-separated keywords or a short phrase to match with BM25."
        ),
    ],
    k: Annotated[
        int,
        Field(description="Maximum number of documents to return."),
    ] = 10,
    target_uri: Annotated[
        str,
        Field(
            description=(
                "Optional viking:// subtree to restrict results to, "
                "e.g. viking://resources/multihoprag/health"
            )
        ),
    ] = "",
) -> str:
    """Search the OpenViking document corpus by keyword (BM25).

    Use this for exact-term recall: names, products, numbers, technical terms.
    Returns ranked documents as viking:// URIs with a relevance score and a
    short snippet. Every hit is a file URI that read_summary, viking_grep and
    read_file all accept directly.
    """
    try:
        hits = search_documents(query, k=k, target_uri=target_uri)
    except FileNotFoundError as exc:
        return f"Keyword index corpus not found: {exc}"
    except (OSError, ValueError) as exc:
        return f"Keyword search failed: {exc}"
    return format_hits(hits, query)


# ---------------------------------------------------------------------------
# CLI: python -m openviking_agent.keyword_search "<query>" [-k N]
# ---------------------------------------------------------------------------
def _main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="keyword_search",
        description="BM25 keyword search over the local MultiHopRAG mirror.",
    )
    parser.add_argument("query", nargs="+", help="Query terms.")
    parser.add_argument("-k", "--limit", type=int, default=10, help="Max documents.")
    parser.add_argument(
        "--target-uri", default="", help="Restrict to a viking:// subtree."
    )
    parser.add_argument(
        "--min-score", type=float, default=None, help="Minimum BM25 score."
    )
    parser.add_argument(
        "--root", default=None, help="Corpus root (default: data/multihoprag)."
    )
    parser.add_argument(
        "--rebuild", action="store_true", help="Ignore the cached index."
    )
    args = parser.parse_args(argv)

    query = " ".join(args.query)
    try:
        hits = search_documents(
            query,
            k=args.limit,
            target_uri=args.target_uri,
            min_score=args.min_score,
            corpus_root=args.root,
            rebuild=args.rebuild,
        )
    except (OSError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(format_hits(hits, query))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main(sys.argv[1:]))
