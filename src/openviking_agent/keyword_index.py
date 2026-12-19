"""Client-side BM25 keyword index over the local MultiHopRAG corpus mirror.

OpenViking's server-side keyword search (``search(search_type="keywords")``)
needs a full-text index in the vector backend, which the local backend used by
this project does not provide -- the server answers with
``InvalidArgumentError: Keyword search is not supported ...``. BM25 is therefore
built here, on the client, and OpenViking stays the storage/read layer: every
hit is a real ``viking://`` URI that the agent can feed to ``read``, ``grep`` or
``read_summary``.

The corpus is the Markdown mirror in ``data/multihoprag`` (one ``article.md``
per document)::

    data/multihoprag/<category>/<dir_name>/article.md
        -> viking://resources/multihoprag/<category>/<dir_name>/article.md

Indexing the full corpus is cheap (roughly 0.5 s to parse/tokenize and 0.3 s to
build BM25), so the index is cached as a single pickle next to the corpus and
rebuilt whenever the corpus fingerprint changes.
"""

from __future__ import annotations

import os
import pickle
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from rank_bm25 import BM25Plus

VIKING_ROOT = "viking://resources/multihoprag"
INDEX_VERSION = 1
DEFAULT_CHUNK_CHARS = 1200
SNIPPET_RADIUS = 160
CACHE_DIRNAME = ".bm25_index"

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_HEADING_RE = re.compile(r"^#\s+(.*\S)\s*$")
_META_RE = re.compile(r"^\*([^*]+)\*$")
_PARAGRAPH_RE = re.compile(r"\n\s*\n")
_WS_RE = re.compile(r"\s+")

STOPWORDS = frozenset(
    """a about above after again against all am an and any are as at be because been
    before being below between both but by can did do does doing down during each few
    for from further had has have having he her here hers herself him himself his how i
    if in into is it its itself just me more most my myself no nor not now of off on once
    only or other our ours ourselves out over own same she should so some such than that
    the their theirs them themselves then there these they this those through to too under
    until up very was we were what when where which while who whom why will with would you
    your yours yourself yourselves""".split()  # noqa: SIM905 - more readable as prose
)


def tokenize(text: str) -> list[str]:
    """Lowercase alphanumeric tokens with stopwords and single characters removed."""
    return [
        t for t in _TOKEN_RE.findall(text.lower()) if len(t) > 1 and t not in STOPWORDS
    ]


@dataclass(frozen=True)
class Chunk:
    """One indexed passage of a document."""

    uri: str
    chunk_index: int
    title: str
    category: str
    source: str
    text: str


@dataclass(frozen=True)
class Hit:
    """A document-level search result."""

    uri: str
    score: float
    snippet: str
    title: str
    category: str


def parse_article(text: str) -> tuple[str, dict[str, str], list[str]]:
    """Split an ``article.md`` body into ``(title, metadata, paragraphs)``."""
    lines = text.splitlines()
    title = ""
    if lines:
        heading = _HEADING_RE.match(lines[0])
        if heading:
            title = heading.group(1).strip()
            lines = lines[1:]

    metadata: dict[str, str] = {}
    while lines and not lines[0].strip():
        lines.pop(0)
    if lines:
        meta = _META_RE.match(lines[0].strip())
        if meta:
            fields = [field.strip() for field in meta.group(1).split("|")]
            if len(fields) >= 3:
                metadata["source"] = fields[0]
                metadata["published_at"] = fields[-2]
                metadata["category"] = fields[-1]
                if len(fields) > 3:
                    metadata["author"] = " | ".join(fields[1:-2])
            lines = lines[1:]

    body = "\n".join(lines)
    paragraphs = [p.strip() for p in _PARAGRAPH_RE.split(body) if p.strip()]
    return title, metadata, paragraphs


def chunk_paragraphs(
    paragraphs: Sequence[str], max_chars: int = DEFAULT_CHUNK_CHARS
) -> list[str]:
    """Pack paragraphs into chunks of at most ``max_chars`` characters."""
    chunks: list[str] = []
    buffer = ""
    for paragraph in paragraphs:
        if buffer and len(buffer) + len(paragraph) + 2 > max_chars:
            chunks.append(buffer)
            buffer = paragraph
        else:
            buffer = f"{buffer}\n\n{paragraph}" if buffer else paragraph
        while len(buffer) > max_chars:
            chunks.append(buffer[:max_chars])
            buffer = buffer[max_chars:]
    if buffer:
        chunks.append(buffer)
    return chunks


def derive_uri(path: Path | str, corpus_root: Path | str) -> str:
    """Map a local ``article.md`` path onto its ``viking://`` URI."""
    relative = Path(path).resolve().relative_to(Path(corpus_root).resolve()).as_posix()
    return f"{VIKING_ROOT}/{relative}"


def document_in_scope(uri: str, document_ids: Sequence[str] | None) -> bool:
    """True when ``uri`` belongs to one of the opaque ``document_ids``.

    The Workflow treats document ids as opaque strings; this retrieval-layer
    helper is where they are matched against the corpus URI layout. An id
    matches when it equals the URI, is a prefix of the URI, or matches a path
    segment exactly or as a ``<id>_`` prefix (e.g. ``doc-0066`` matches
    ``.../doc-0066_ozempic/article.md``).
    """
    if not document_ids:
        return True
    path = uri.removeprefix("viking://").strip("/")
    segments = path.split("/") if path else []
    for raw in document_ids:
        doc_id = str(raw).strip()
        if not doc_id:
            continue
        if uri == doc_id or uri.startswith(doc_id):
            return True
        if any(
            segment == doc_id or segment.startswith(f"{doc_id}_")
            for segment in segments
        ):
            return True
    return False


def make_snippet(text: str, tokens: Sequence[str], radius: int = SNIPPET_RADIUS) -> str:
    """Return a whitespace-normalised window around the first query term match."""
    flat = _WS_RE.sub(" ", text).strip()
    if not tokens:
        return flat[: radius * 2]
    alternatives = "|".join(
        re.escape(token) for token in sorted(set(tokens), key=len, reverse=True)
    )
    match = re.search(rf"\b(?:{alternatives})\b", flat, re.IGNORECASE)
    if match is None:
        return flat[: radius * 2] + ("…" if len(flat) > radius * 2 else "")
    start = max(0, match.start() - radius)
    end = min(len(flat), match.end() + radius)
    snippet = flat[start:end].strip()
    return ("…" if start > 0 else "") + snippet + ("…" if end < len(flat) else "")


def default_corpus_root() -> Path:
    """Resolve the corpus root: env override, repo checkout, else CWD-relative."""
    override = os.getenv("OPENVIKING_KEYWORD_CORPUS")
    if override:
        return Path(override).expanduser()
    checkout = Path(__file__).resolve().parents[2] / "data" / "multihoprag"
    if checkout.is_dir():
        return checkout
    return Path("data/multihoprag")


def corpus_fingerprint(corpus_root: Path, chunk_chars: int) -> dict:
    """Describe the corpus cheaply enough to detect additions, edits and removals."""
    files = []
    for path in sorted(corpus_root.rglob("article.md")):
        try:
            stat = path.stat()
        except OSError:
            continue
        files.append(
            [path.relative_to(corpus_root).as_posix(), stat.st_size, stat.st_mtime_ns]
        )
    return {
        "version": INDEX_VERSION,
        "chunk_chars": chunk_chars,
        "root": str(corpus_root.resolve()),
        "files": files,
    }


class KeywordIndex:
    """A BM25 index over paragraph chunks, aggregated to document-level hits."""

    def __init__(
        self,
        chunks: Sequence[Chunk],
        corpus_root: Path | str,
        chunk_chars: int = DEFAULT_CHUNK_CHARS,
        fingerprint: dict | None = None,
    ) -> None:
        self.corpus_root = Path(corpus_root)
        self.chunk_chars = chunk_chars
        self.fingerprint = fingerprint
        # Title tokens are prepended so title matches rank up without polluting
        # the returned snippet.
        self.chunks: list[Chunk] = [
            chunk for chunk in chunks if tokenize(f"{chunk.title} {chunk.text}")
        ]
        self._tokenized = [
            tokenize(f"{chunk.title} {chunk.text}") for chunk in self.chunks
        ]
        self._token_sets = [frozenset(tokens) for tokens in self._tokenized]
        # BM25Plus never produces negative or zero IDF for frequent terms, which
        # keeps ranking usable on small corpora and narrow subtrees. It does add
        # its delta to every document, so search() requires term overlap.
        self._bm25 = BM25Plus(self._tokenized) if self._tokenized else None

    def __len__(self) -> int:
        return len(self.chunks)

    @property
    def document_count(self) -> int:
        return len({chunk.uri for chunk in self.chunks})

    def search(
        self,
        query: str,
        k: int = 10,
        target_uri: str = "",
        min_score: float | None = None,
        document_ids: Sequence[str] | None = None,
    ) -> list[Hit]:
        """Rank documents by their best-matching chunk.

        ``target_uri`` is applied as a prefix filter after scoring, so IDF stays
        corpus-wide: scores inside a subtree stay comparable to the whole corpus
        but are not re-normalised for it. Only chunks that share at least one
        query token are considered, so BM25Plus' per-document delta never ranks
        unrelated chunks on its own. ``document_ids`` restricts hits to the
        given opaque document ids (see :func:`document_in_scope`).
        """
        tokens = tokenize(query)
        if not tokens or self._bm25 is None or k <= 0:
            return []
        prefix = (target_uri or "").strip().rstrip("/")
        if prefix and not prefix.startswith("viking://"):
            raise ValueError(f"Expected a viking:// URI, got {target_uri!r}.")

        scores = self._bm25.get_scores(tokens)
        best: dict[str, tuple[float, int]] = {}
        query_tokens = set(tokens)
        for index, score in enumerate(scores):
            if min_score is not None and score < min_score:
                continue
            if not query_tokens & self._token_sets[index]:
                continue
            chunk = self.chunks[index]
            if prefix and not chunk.uri.startswith(prefix):
                continue
            if not document_in_scope(chunk.uri, document_ids):
                continue
            current = best.get(chunk.uri)
            if current is None or score > current[0]:
                best[chunk.uri] = (score, index)

        hits = [
            Hit(
                uri=uri,
                score=score,
                snippet=make_snippet(self.chunks[index].text, tokens),
                title=self.chunks[index].title,
                category=self.chunks[index].category,
            )
            for uri, (score, index) in best.items()
        ]
        hits.sort(key=lambda hit: (-hit.score, hit.uri))
        return hits[:k]


def build_index(
    corpus_root: Path | str | None = None,
    chunk_chars: int = DEFAULT_CHUNK_CHARS,
) -> KeywordIndex:
    """Parse every ``article.md`` under ``corpus_root`` and build a fresh index."""
    root = Path(corpus_root) if corpus_root else default_corpus_root()
    if not root.is_dir():
        raise FileNotFoundError(
            f"Corpus directory {root} does not exist. Set OPENVIKING_KEYWORD_CORPUS "
            "or pass corpus_root explicitly."
        )

    chunks: list[Chunk] = []
    for path in sorted(root.rglob("article.md")):
        title, metadata, paragraphs = parse_article(path.read_text(encoding="utf-8"))
        uri = derive_uri(path, root)
        for position, text in enumerate(chunk_paragraphs(paragraphs, chunk_chars)):
            chunks.append(
                Chunk(
                    uri=uri,
                    chunk_index=position,
                    title=title,
                    category=metadata.get("category", ""),
                    source=metadata.get("source", ""),
                    text=text,
                )
            )
    if not chunks:
        raise ValueError(f"No article.md files found under {root}.")
    return KeywordIndex(
        chunks, root, chunk_chars, corpus_fingerprint(root, chunk_chars)
    )


def cache_path(corpus_root: Path | str, cache_dir: Path | str | None = None) -> Path:
    """Location of the cached index pickle for ``corpus_root``."""
    root = Path(corpus_root)
    base = Path(cache_dir) if cache_dir else root.parent / CACHE_DIRNAME
    return base / f"{root.name}-bm25-v{INDEX_VERSION}.pkl"


def save_index(index: KeywordIndex, path: Path | str | None = None) -> Path:
    """Persist ``index`` so later processes can skip parsing and tokenising."""
    target = Path(path) if path else cache_path(index.corpus_root)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "fingerprint": index.fingerprint,
        "chunk_chars": index.chunk_chars,
        "chunks": index.chunks,
    }
    with target.open("wb") as handle:
        pickle.dump(payload, handle)
    return target


def load_index(
    corpus_root: Path | str | None = None,
    *,
    chunk_chars: int = DEFAULT_CHUNK_CHARS,
    cache_dir: Path | str | None = None,
) -> KeywordIndex | None:
    """Load the cached index, or ``None`` when it is missing or stale."""
    root = Path(corpus_root) if corpus_root else default_corpus_root()
    path = cache_path(root, cache_dir)
    if not path.is_file():
        return None
    try:
        with path.open("rb") as handle:
            payload = pickle.load(handle)
    except (
        OSError,
        EOFError,
        pickle.UnpicklingError,
        AttributeError,
        ImportError,
        ValueError,
    ):
        return None
    if not isinstance(payload, dict) or "chunks" not in payload:
        return None
    if payload.get("fingerprint") != corpus_fingerprint(root, chunk_chars):
        return None
    return KeywordIndex(payload["chunks"], root, chunk_chars, payload["fingerprint"])


_INDEX_CACHE: dict[tuple[str, int], KeywordIndex] = {}


def get_index(
    corpus_root: Path | str | None = None,
    *,
    chunk_chars: int = DEFAULT_CHUNK_CHARS,
    rebuild: bool = False,
    cache_dir: Path | str | None = None,
) -> KeywordIndex:
    """Return a process-wide index, building and caching it on first use."""
    root = Path(corpus_root) if corpus_root else default_corpus_root()
    key = (str(root.resolve()), chunk_chars)
    if not rebuild and key in _INDEX_CACHE:
        return _INDEX_CACHE[key]

    index = (
        None
        if rebuild
        else load_index(root, chunk_chars=chunk_chars, cache_dir=cache_dir)
    )
    if index is None:
        index = build_index(root, chunk_chars)
        try:
            save_index(index, cache_path(root, cache_dir))
        except OSError:
            pass  # the cache is an optimisation; search still works without it
    _INDEX_CACHE[key] = index
    return index


def reset_cache() -> None:
    """Drop in-process indexes (used by tests and after corpus edits)."""
    _INDEX_CACHE.clear()
