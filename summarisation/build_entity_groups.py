"""Group the documents of ``data/entities.json`` by the entities they share.

An *entity group* is the set of documents that mention the same entity, keyed
on ``name + category`` (case-insensitive), exactly like
``Scripts/entity_group_stats.py``. Every group gets a stable ``entity_id``
(``org-google``, ``person-john-smith``, ...) that names its output folders and
its entry in ``data/entity_index.json``.

Groups smaller than ``min_articles`` (default 2) are not groups and never enter
the index: an entity mentioned in a single article has nothing to summarise.

Run it standalone to inspect the groups or to (re)build the index::

    uv run python summarisation/build_entity_groups.py --print-sizes
    uv run python summarisation/build_entity_groups.py --group-size 17
    uv run python summarisation/build_entity_groups.py --json data/entity_index.json
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# Allow ``python summarisation/build_entity_groups.py`` (script) as well as
# ``python -m summarisation.build_entity_groups`` (module): as a script there is
# no package context, so set one up explicitly.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = "summarisation"

from extraction.schemas import DocumentEntities, EntityCategory

from .config import Settings, get_settings
from .utils import (
    configure_stdio,
    data_relative,
    entity_id_for,
    format_group_line,
    group_summary_path,
    has_summary,
    individual_summary_path,
    load_documents,
    normalise_name,
    write_json,
)

BAR_WIDTH = 20


@dataclass(frozen=True)
class EntityGroup:
    """One entity and the documents that mention it."""

    entity_id: str
    name: str
    category: EntityCategory
    article_ids: tuple[str, ...]
    aliases: tuple[str, ...] = ()

    @property
    def size(self) -> int:
        """Number of distinct documents in the group."""
        return len(self.article_ids)

    @property
    def label(self) -> str:
        """``Google (ORGANIZATION)``."""
        return f"{self.name} ({self.category.value})"


@dataclass
class _Bucket:
    """Documents and surface forms collected for one ``name + category`` key."""

    doc_ids: set[str] = field(default_factory=set)
    surfaces: Counter[str] = field(default_factory=Counter)


def assign_entity_ids(
    entries: Sequence[tuple[str, EntityCategory]],
) -> list[str]:
    """Turn ``(name, category)`` pairs into unique, stable entity ids.

    The first entry keeps the plain id (``org-google``); later entries whose
    slug collides get ``-2``, ``-3``, ... in the order given, so the caller must
    pass them in a deterministic order (``build_entity_groups`` sorts by name
    length and then alphabetically, so the plain slug goes to the plain name).
    """
    used: set[str] = set()
    ids: list[str] = []
    for name, category in entries:
        base = entity_id_for(name, category)
        candidate = base
        suffix = 2
        while candidate in used:
            candidate = f"{base}-{suffix}"
            suffix += 1
        used.add(candidate)
        ids.append(candidate)
    return ids


def _collect(
    documents: Sequence[DocumentEntities], *, case_sensitive: bool
) -> dict[tuple[str, EntityCategory], _Bucket]:
    """Map every ``(normalised name, category)`` key to its bucket."""
    buckets: dict[tuple[str, EntityCategory], _Bucket] = {}
    for record in documents:
        for entity in record.entities:
            name = normalise_name(entity.name, case_sensitive=case_sensitive)
            if not name:
                continue
            key = (name, entity.category)
            bucket = buckets.get(key)
            if bucket is None:
                bucket = buckets[key] = _Bucket()
            bucket.doc_ids.add(record.doc_id)
            bucket.surfaces[entity.name.strip()] += 1
    return buckets


def build_entity_groups(
    documents: Sequence[DocumentEntities],
    *,
    min_articles: int = 2,
    case_sensitive: bool = False,
) -> list[EntityGroup]:
    """Build every group of at least ``min_articles`` documents, largest first."""
    lowest = max(1, min_articles)
    buckets = _collect(documents, case_sensitive=case_sensitive)
    ordered = sorted(
        (item for item in buckets.items() if len(item[1].doc_ids) >= lowest),
        key=lambda item: (-len(item[1].doc_ids), item[0][0], item[0][1].value),
    )
    names = [bucket.surfaces.most_common(1)[0][0] for _, bucket in ordered]
    categories = [key[1] for key, _ in ordered]
    # Ids are handed out in name order (shorter names first, then alphabetical)
    # and not in size order, so they stay stable when a group grows or shrinks
    # and the plain slug goes to the plain name: "org-paramount" is Paramount,
    # "org-paramount-2" is Paramount+.
    id_pairs = sorted(
        zip(names, categories),
        key=lambda pair: (len(pair[0]), pair[0].casefold(), pair[1].value),
    )
    ids_by_pair = dict(zip(id_pairs, assign_entity_ids(id_pairs)))
    return [
        EntityGroup(
            entity_id=ids_by_pair[(name, category)],
            name=name,
            category=category,
            article_ids=tuple(sorted(bucket.doc_ids)),
            aliases=tuple(sorted(bucket.surfaces)),
        )
        for (_, bucket), name, category in zip(ordered, names, categories)
    ]


def size_histogram(groups: Sequence[EntityGroup]) -> list[tuple[int, int]]:
    """``(group size, number of groups)`` pairs, sorted by size."""
    return sorted(Counter(group.size for group in groups).items())


def groups_by_size(
    groups: Sequence[EntityGroup], size: int
) -> list[EntityGroup]:
    """Groups that appear in exactly ``size`` documents."""
    return [group for group in groups if group.size == size]


def select_groups(
    groups: Sequence[EntityGroup],
    *,
    sizes: Collection[int] | None = None,
    entity_ids: Collection[str] | None = None,
    names: Collection[str] | None = None,
    categories: Collection[EntityCategory] | None = None,
    min_articles: int | None = None,
    limit: int = 0,
) -> list[EntityGroup]:
    """Filter groups by size, id, name or category (all filters are ANDed)."""
    wanted_sizes = set(sizes or ())
    wanted_ids = {value.casefold() for value in entity_ids or ()}
    wanted_names = {normalise_name(value) for value in names or ()}
    wanted_categories = set(categories or ())
    selected = [
        group
        for group in groups
        if (not wanted_sizes or group.size in wanted_sizes)
        and (not wanted_ids or group.entity_id.casefold() in wanted_ids)
        and (not wanted_names or normalise_name(group.name) in wanted_names)
        and (not wanted_categories or group.category in wanted_categories)
        and (min_articles is None or group.size >= min_articles)
    ]
    return selected[:limit] if limit > 0 else selected


# ---------------------------------------------------------------------------
# Entity index
# ---------------------------------------------------------------------------
def build_index(
    groups: Sequence[EntityGroup], settings: Settings
) -> dict[str, dict[str, Any]]:
    """The ``entity_index.json`` payload: one entry per group, keyed by id.

    ``summary_file`` is ``null`` until the group summary exists on disk, so the
    index doubles as a progress report; ``individual_summaries`` counts the
    per-document notes that are already written.
    """
    data_root = settings.entities_path.parent
    index: dict[str, dict[str, Any]] = {}
    for group in groups:
        group_path = group_summary_path(settings, group.entity_id)
        notes_done = sum(
            1
            for article_id in group.article_ids
            if has_summary(
                individual_summary_path(settings, group.entity_id, article_id)
            )
        )
        index[group.entity_id] = {
            "entity_id": group.entity_id,
            "name": group.name,
            "category": group.category.value,
            "article_ids": list(group.article_ids),
            "article_count": group.size,
            "summary_file": (
                data_relative(group_path, data_root)
                if has_summary(group_path)
                else None
            ),
            "individual_summaries": notes_done,
        }
    return dict(sorted(index.items()))


def write_index(
    settings: Settings, groups: Sequence[EntityGroup]
) -> dict[str, dict[str, Any]]:
    """Build and write the entity index, returning the payload."""
    index = build_index(groups, settings)
    write_json(settings.index_path, index)
    return index


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def format_histogram(groups: Sequence[EntityGroup]) -> list[str]:
    """The group size distribution as aligned text lines."""
    histogram = size_histogram(groups)
    if not histogram:
        return []
    peak = max(count for _, count in histogram)
    lines = ["Group size distribution", "-" * 22]
    for size, count in histogram:
        bar = "#" * max(1, round(BAR_WIDTH * count / peak))
        lines.append(f"  {size:>3} docs  {count:>5}  {bar}")
    return lines


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    parser = argparse.ArgumentParser(
        prog="build-entity-groups",
        description=(
            "Group the documents of entities.json by the entities they share "
            "and write the entity index."
        ),
    )
    parser.add_argument(
        "--entities",
        type=Path,
        default=None,
        help="Entities JSON (default: data/entities.json).",
    )
    parser.add_argument(
        "--min-articles",
        type=int,
        default=None,
        help="Smallest group to keep (default: 2).",
    )
    parser.add_argument(
        "--group-size",
        type=int,
        action="append",
        default=None,
        metavar="N",
        help="List the groups appearing in exactly N documents (repeatable).",
    )
    parser.add_argument(
        "--print-sizes",
        action="store_true",
        help="Print the group size distribution.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="How many groups to list per --group-size (default: 10).",
    )
    parser.add_argument(
        "--json",
        type=Path,
        default=None,
        help="Write the entity index here (default: data/entity_index.json).",
    )
    parser.add_argument(
        "--no-index",
        action="store_true",
        help="Do not write the entity index.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Build the groups, print what was asked and write the index."""
    args = build_parser().parse_args(argv)
    configure_stdio()

    settings = get_settings()
    overrides: dict[str, Any] = {}
    if args.entities is not None:
        overrides["entities_path"] = args.entities
    if args.min_articles is not None:
        overrides["min_group_articles"] = args.min_articles
    if args.json is not None:
        overrides["index_path"] = args.json
    if overrides:
        settings = settings.model_copy(update=overrides)

    try:
        documents = load_documents(settings.entities_path)
    except FileNotFoundError:
        print(f"Error: {settings.entities_path} does not exist", file=sys.stderr)
        return 1
    except (OSError, TypeError, ValueError) as exc:
        print(f"Error: cannot read {settings.entities_path}: {exc}", file=sys.stderr)
        return 1
    if not documents:
        print(f"Error: no documents in {settings.entities_path}", file=sys.stderr)
        return 1

    groups = build_entity_groups(
        documents, min_articles=settings.min_group_articles
    )

    print(f"documents: {len(documents)}")
    print(f"groups:    {len(groups)} (>= {settings.min_group_articles} documents)")
    if args.print_sizes:
        print()
        print("\n".join(format_histogram(groups)))
    if args.group_size:
        selected = select_groups(groups, sizes=args.group_size)
        sizes = ", ".join(str(size) for size in args.group_size)
        print()
        print(f"Groups of size {sizes}: {len(selected)}")
        for group in selected[: max(0, args.top)]:
            print(f"{format_group_line(group)}  {group.entity_id}")

    if not args.no_index:
        write_index(settings, groups)
        print()
        print(f"index:     {settings.index_path} ({len(groups)} groups)")
    return 0


__all__ = [
    "EntityGroup",
    "assign_entity_ids",
    "build_entity_groups",
    "build_index",
    "build_parser",
    "format_histogram",
    "groups_by_size",
    "main",
    "select_groups",
    "size_histogram",
    "write_index",
]


if __name__ == "__main__":
    raise SystemExit(main())