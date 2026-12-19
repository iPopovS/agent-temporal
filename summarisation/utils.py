"""Small helpers shared by the summarisation modules.

Loading, name normalisation, entity ids, output paths and JSON/text I/O live
here so the other modules stay focused on grouping, prompting and orchestration.

``normalise_name`` is deliberately identical to the one in
``Scripts/entity_group_stats.py``: the groups built here must reproduce the
size distribution that script reports.
"""

from __future__ import annotations

import json
import re
import sys
import unicodedata
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from extraction.schemas import Article, DocumentEntities, EntityCategory

if TYPE_CHECKING:  # pragma: no cover - import cycle guard for type checkers
    from .config import Settings

_WHITESPACE = re.compile(r"\s+")
_QUOTES = "\"'“”‘’"
_SLUG_SEPARATORS = re.compile(r"[^0-9a-z]+")

# ``org-google``, ``person-john-smith``, ``loc-gaza``, ...
CATEGORY_PREFIX: dict[EntityCategory, str] = {
    EntityCategory.PERSON: "person",
    EntityCategory.ORGANIZATION: "org",
    EntityCategory.LOCATION: "loc",
    EntityCategory.PRODUCT: "product",
    EntityCategory.EVENT: "event",
}

DEFAULT_SLUG = "unnamed"
SUMMARY_FILENAME = "summarisation.txt"


# ---------------------------------------------------------------------------
# Names and ids
# ---------------------------------------------------------------------------
def normalise_name(name: str, *, case_sensitive: bool = False) -> str:
    """Collapse whitespace, strip quotes and (by default) case-fold a name."""
    flat = _WHITESPACE.sub(" ", unicodedata.normalize("NFKC", name)).strip()
    flat = flat.strip(_QUOTES).strip()
    return flat if case_sensitive else flat.casefold()


def slugify(text: str) -> str:
    """Turn a name into a filesystem-safe slug (``A.J. Hinch`` -> ``a-j-hinch``)."""
    slug = _SLUG_SEPARATORS.sub(
        "-", unicodedata.normalize("NFKC", text).casefold()
    ).strip("-")
    return slug or DEFAULT_SLUG


def entity_id_for(name: str, category: EntityCategory) -> str:
    """The base id of a group: category prefix plus the slugified name."""
    return f"{CATEGORY_PREFIX[category]}-{slugify(name)}"


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def load_documents(path: Path) -> list[DocumentEntities]:
    """Read ``entities.json`` and validate every record."""
    if not path.is_file():
        raise FileNotFoundError(path)
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, list):
        raise TypeError("expected a JSON array of {doc_id, entities} records")
    return [DocumentEntities.model_validate(record) for record in payload]


def load_articles(path: Path) -> dict[str, Article]:
    """Read ``articles.jsonl`` into a ``doc_id -> Article`` mapping."""
    if not path.is_file():
        raise FileNotFoundError(path)
    articles: dict[str, Article] = {}
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            article = Article.model_validate(json.loads(line))
            articles[article.id] = article
    return articles


def mention_windows(
    text: str,
    name: str,
    *,
    window_chars: int = 600,
    max_windows: int = 8,
) -> list[str]:
    """Character windows around each mention of ``name`` (case-insensitive).

    Used for articles longer than ``max_document_chars``: sending the passages
    that actually mention the entity keeps the prompt small without losing the
    evidence the note is supposed to be built from.

    Windows are centred on the match and then widened to the nearest sentence
    boundary, so a mention inside one very long sentence is never clipped away.
    """
    needle = normalise_name(name)
    if not needle:
        return []
    pattern = re.compile(
        r"\s+".join(re.escape(part) for part in needle.split()), re.IGNORECASE
    )
    windows: list[str] = []
    for match in pattern.finditer(text):
        start, end = match.start(), match.end()
        left = max(0, start - window_chars // 2)
        right = min(len(text), end + window_chars // 2)
        sentence_start = text.rfind(". ", left, start)
        if sentence_start != -1:
            left = sentence_start + 2
        sentence_end = text.find(". ", end, right)
        if sentence_end != -1:
            right = sentence_end + 1
        if right - left > window_chars:
            right = left + window_chars
        window = text[left:right].strip()
        if left > 0:
            window = f"... {window}"
        if right < len(text):
            window = f"{window} ..."
        if window and window not in windows:
            windows.append(window)
        if len(windows) >= max_windows:
            break
    return windows


# ---------------------------------------------------------------------------
# Output paths
# ---------------------------------------------------------------------------
def individual_summary_path(
    settings: Settings, entity_id: str, article_id: str
) -> Path:
    """``data/summarisations/individual/{entity_id}/{article_id}/summarisation.txt``."""
    return settings.individual_root / entity_id / article_id / SUMMARY_FILENAME


def group_summary_path(settings: Settings, entity_id: str) -> Path:
    """``data/summarisations/group/{entity_id}/summarisation.txt``."""
    return settings.group_root / entity_id / SUMMARY_FILENAME


def data_relative(path: Path, data_root: Path) -> str:
    """``path`` relative to the ``data`` folder, with forward slashes."""
    try:
        relative = path.resolve().relative_to(data_root.resolve())
    except ValueError:
        return path.as_posix()
    return relative.as_posix()


# ---------------------------------------------------------------------------
# I/O
# ---------------------------------------------------------------------------
def has_summary(path: Path) -> bool:
    """True when ``path`` exists and is not empty."""
    try:
        return path.is_file() and path.stat().st_size > 0
    except OSError:
        return False


def read_text(path: Path) -> str:
    """Read a UTF-8 text file."""
    return path.read_text(encoding="utf-8")


def write_text(path: Path, text: str) -> None:
    """Write ``text`` as UTF-8 with exactly one trailing newline."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.rstrip() + "\n", encoding="utf-8")


def read_json(path: Path) -> Any:
    """Read a UTF-8 JSON file."""
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def write_json(path: Path, payload: Any) -> None:
    """Write pretty-printed UTF-8 JSON with a trailing newline."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def configure_stdio() -> None:
    """Write UTF-8 to the console so entity names are not mangled on Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")


def format_group_line(group: Any, *, sample: int = 5) -> str:
    """One ``size  name (CATEGORY)  e.g. doc-...`` line for a group."""
    ids: Sequence[str] = group.article_ids
    shown = ", ".join(ids[:sample])
    more = "" if len(ids) <= sample else ", ..."
    return (
        f"  {group.size:>3} docs  {group.name} ({group.category.value})  "
        f"e.g. {shown}{more}"
    )


__all__ = [
    "CATEGORY_PREFIX",
    "DEFAULT_SLUG",
    "SUMMARY_FILENAME",
    "configure_stdio",
    "data_relative",
    "entity_id_for",
    "format_group_line",
    "group_summary_path",
    "has_summary",
    "individual_summary_path",
    "load_articles",
    "load_documents",
    "mention_windows",
    "normalise_name",
    "read_json",
    "read_text",
    "slugify",
    "write_json",
    "write_text",
]