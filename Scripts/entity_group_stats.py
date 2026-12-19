"""Statistics over the entity groups in ``data/entities.json``.

An *entity group* is the set of documents that mention the same entity. With
the default key (``name+category``, case-insensitive) ``Google``/ORGANIZATION
mentioned in three articles forms one group of three documents; the same name
under another category is a different group.

The report answers:

* how many groups exist and how many are shared by more than one document
  (the headline number);
* the size distribution of the groups: maximum, mean, median, p90, histogram;
* the same breakdown per entity category (PERSON, ORGANIZATION, LOCATION,
  PRODUCT, EVENT);
* how many documents take part in at least one shared group, and which
  documents share the most entities;
* how many documents have an *identical* entity set (the strict reading of
  "documents that share the same entities");
* optionally (``--components``) how many disjoint clusters of documents the
  shared entities connect.

Run it from the repo root::

    uv run python Scripts/entity_group_stats.py
    uv run python Scripts/entity_group_stats.py --group-by name --top 20
    uv run python Scripts/entity_group_stats.py --json data/entity_groups.json
"""

from __future__ import annotations

import argparse
import json
import math
import re
import statistics
import sys
import unicodedata
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# Allow ``python Scripts/entity_group_stats.py`` (script) as well as
# ``python -m Scripts.entity_group_stats`` (module): as a script there is no
# package context, so set one up explicitly.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = "Scripts"

from extraction.schemas import DocumentEntities, EntityCategory

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = REPO_ROOT / "data" / "entities.json"
DEFAULT_MIN_DOCS = 2
DEFAULT_TOP = 10
SAMPLE_DOCS = 5
BAR_WIDTH = 20
GROUP_BY_CHOICES = ("name+category", "name")

_WHITESPACE = re.compile(r"\s+")
_QUOTES = "\"'“”‘’"


def normalise_name(name: str, *, case_sensitive: bool = False) -> str:
    """Collapse whitespace, strip quotes and (by default) case-fold a name."""
    flat = _WHITESPACE.sub(" ", unicodedata.normalize("NFKC", name)).strip()
    flat = flat.strip(_QUOTES).strip()
    return flat if case_sensitive else flat.casefold()


@dataclass(frozen=True)
class EntityKey:
    """The identity of a group: a normalised name plus an optional category."""

    name: str
    category: EntityCategory | None = None

    @property
    def category_label(self) -> str:
        """Category name for display, or ``ANY`` when categories are merged."""
        return self.category.value if self.category is not None else "ANY"


@dataclass
class Group:
    """One entity and the documents that mention it."""

    key: EntityKey
    doc_ids: set[str] = field(default_factory=set)
    surfaces: Counter[str] = field(default_factory=Counter)

    @property
    def size(self) -> int:
        """Number of distinct documents in the group."""
        return len(self.doc_ids)

    @property
    def label(self) -> str:
        """The most frequent surface form of the entity."""
        if not self.surfaces:
            return self.key.name
        return self.surfaces.most_common(1)[0][0]


def build_groups(
    documents: Sequence[DocumentEntities],
    *,
    group_by: str = "name+category",
    case_sensitive: bool = False,
) -> dict[EntityKey, Group]:
    """Map every entity key to the set of documents that mention it."""
    if group_by not in GROUP_BY_CHOICES:
        raise ValueError(
            f"Unknown group_by {group_by!r}; use one of {GROUP_BY_CHOICES}."
        )
    groups: dict[EntityKey, Group] = {}
    for record in documents:
        for entity in record.entities:
            name = normalise_name(entity.name, case_sensitive=case_sensitive)
            if not name:
                continue
            category = entity.category if group_by == "name+category" else None
            key = EntityKey(name=name, category=category)
            group = groups.get(key)
            if group is None:
                group = groups[key] = Group(key=key)
            group.doc_ids.add(record.doc_id)
            group.surfaces[entity.name.strip()] += 1
    return groups


@dataclass(frozen=True)
class CategoryStats:
    """Per-category totals (always keyed on name + category).

    ``documents`` counts every document with at least one entity of the
    category, so singleton entities are included.
    """

    category: str
    mentions: int
    distinct: int
    shared_groups: int
    max_size: int
    mean_shared: float
    documents: int


@dataclass(frozen=True)
class GroupStats:
    """Everything the report and the JSON dump need."""

    input_path: str
    group_key: str
    case_sensitive: bool
    min_docs: int
    documents: int
    documents_with_entities: int
    mentions: int
    groups: int
    shared_groups: int
    singleton_groups: int
    max_size: int
    max_group: Group | None
    mean_all: float
    mean_shared: float
    median_shared: float
    stdev_shared: float
    p90_shared: float
    histogram: list[tuple[int, int]]
    top_groups: list[Group]
    categories: list[CategoryStats]
    docs_in_shared_group: int
    isolated_docs: int
    mean_shared_entities_per_doc: float
    top_docs: list[tuple[str, int]]
    identical_set_groups: int
    identical_set_docs: int
    largest_identical_set: int
    components: list[int] | None


def _percentile(values: Sequence[int], fraction: float) -> float:
    """Linearly interpolated percentile of a possibly empty sequence."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(ordered[lower])
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


class _DisjointSet:
    """Union-find over document ids, for the optional component count."""

    def __init__(self) -> None:
        self._parent: dict[str, str] = {}

    def find(self, item: str) -> str:
        root = item
        while self._parent.setdefault(root, root) != root:
            root = self._parent[root]
        while self._parent[item] != root:
            self._parent[item], item = root, self._parent[item]
        return root

    def union(self, left: str, right: str) -> None:
        left_root, right_root = self.find(left), self.find(right)
        if left_root != right_root:
            self._parent[right_root] = left_root


def _category_stats(
    category: EntityCategory,
    documents: Sequence[DocumentEntities],
    category_groups: Mapping[EntityKey, Group],
    min_docs: int,
) -> CategoryStats:
    """Totals for one category, always keyed on name + category."""
    members = [g for g in category_groups.values() if g.key.category is category]
    shared_sizes = [g.size for g in members if g.size >= min_docs]
    docs_touched: set[str] = set()
    for group in members:
        docs_touched |= group.doc_ids
    mentions = sum(
        1
        for record in documents
        for entity in record.entities
        if entity.category is category
        and normalise_name(entity.name, case_sensitive=True)
    )
    return CategoryStats(
        category=category.value,
        mentions=mentions,
        distinct=len(members),
        shared_groups=len(shared_sizes),
        max_size=max(shared_sizes) if shared_sizes else 0,
        mean_shared=(sum(shared_sizes) / len(shared_sizes) if shared_sizes else 0.0),
        documents=len(docs_touched),
    )


def summarize(
    documents: Sequence[DocumentEntities],
    groups: Mapping[EntityKey, Group],
    category_groups: Mapping[EntityKey, Group],
    *,
    input_path: str = "",
    group_by: str = "name+category",
    case_sensitive: bool = False,
    min_docs: int = DEFAULT_MIN_DOCS,
    top: int = DEFAULT_TOP,
    components: bool = False,
) -> GroupStats:
    """Compute every statistic reported for one grouping."""
    sizes = [group.size for group in groups.values()]
    shared = [group for group in groups.values() if group.size >= min_docs]
    shared_sizes = [group.size for group in shared]

    mentions = sum(
        1
        for record in documents
        for entity in record.entities
        if normalise_name(entity.name, case_sensitive=True)
    )
    documents_with_entities = sum(
        1
        for record in documents
        if any(normalise_name(e.name, case_sensitive=True) for e in record.entities)
    )

    max_group = (
        max(groups.values(), key=lambda group: (group.size, group.label))
        if groups
        else None
    )
    top_groups = sorted(
        shared, key=lambda group: (-group.size, group.label.casefold())
    )[: max(0, top)]

    categories = [
        _category_stats(category, documents, category_groups, min_docs)
        for category in EntityCategory
    ]

    shared_docs: set[str] = set()
    per_doc_shared: Counter[str] = Counter()
    for group in shared:
        shared_docs |= group.doc_ids
        for doc_id in group.doc_ids:
            per_doc_shared[doc_id] += 1

    all_doc_ids = {record.doc_id for record in documents}
    isolated_docs = len(all_doc_ids - shared_docs)

    set_counts = Counter(
        frozenset(
            EntityKey(
                name=normalise_name(entity.name, case_sensitive=case_sensitive),
                category=entity.category if group_by == "name+category" else None,
            )
            for entity in record.entities
            if normalise_name(entity.name, case_sensitive=case_sensitive)
        )
        for record in documents
    )
    set_counts.pop(frozenset(), None)
    identical = [count for count in set_counts.values() if count > 1]

    component_sizes: list[int] | None = None
    if components:
        forest = _DisjointSet()
        for group in shared:
            ordered = sorted(group.doc_ids)
            for doc_id in ordered[1:]:
                forest.union(ordered[0], doc_id)
        roots = Counter(forest.find(doc_id) for doc_id in all_doc_ids)
        component_sizes = sorted(roots.values(), reverse=True)

    return GroupStats(
        input_path=input_path,
        group_key=group_by,
        case_sensitive=case_sensitive,
        min_docs=min_docs,
        documents=len(documents),
        documents_with_entities=documents_with_entities,
        mentions=mentions,
        groups=len(groups),
        shared_groups=len(shared),
        singleton_groups=len(groups) - len(shared),
        max_size=max_group.size if max_group else 0,
        max_group=max_group,
        mean_all=sum(sizes) / len(sizes) if sizes else 0.0,
        mean_shared=sum(shared_sizes) / len(shared_sizes) if shared_sizes else 0.0,
        median_shared=statistics.median(shared_sizes) if shared_sizes else 0.0,
        stdev_shared=(
            statistics.pstdev(shared_sizes) if len(shared_sizes) > 1 else 0.0
        ),
        p90_shared=_percentile(shared_sizes, 0.9),
        histogram=sorted(Counter(shared_sizes).items()),
        top_groups=top_groups,
        categories=categories,
        docs_in_shared_group=len(shared_docs),
        isolated_docs=isolated_docs,
        mean_shared_entities_per_doc=(
            sum(per_doc_shared.values()) / len(documents) if documents else 0.0
        ),
        top_docs=per_doc_shared.most_common(max(0, top)),
        identical_set_groups=len(identical),
        identical_set_docs=sum(identical),
        largest_identical_set=max(set_counts.values()) if set_counts else 0,
        components=component_sizes,
    )


def _row(label: str, value: object, width: int = 34) -> str:
    """One aligned ``label   value`` line of the report."""
    return f"  {label:<{width}}{value}"


def _group_line(position: int, group: Group) -> str:
    """One line of the "largest groups" table."""
    sample = ", ".join(sorted(group.doc_ids)[:SAMPLE_DOCS])
    more = "" if group.size <= SAMPLE_DOCS else ", ..."
    return (
        f"  {position:>3}. {group.size:>3} docs  "
        f"{group.label} ({group.key.category_label})  e.g. {sample}{more}"
    )


def format_report(stats: GroupStats) -> str:
    """Render the statistics as an aligned plain-text report."""
    lines: list[str] = []
    add = lines.append
    add("Entity group statistics")
    add("=" * 22)
    add(f"input:        {stats.input_path}")
    add(
        f"group key:    {stats.group_key} "
        f"({'case-sensitive' if stats.case_sensitive else 'case-insensitive'})"
    )
    add(f"shared when:  an entity appears in >= {stats.min_docs} documents")
    add("")

    add("Documents")
    add("-" * 9)
    add(_row("documents", stats.documents))
    add(_row("documents with entities", stats.documents_with_entities))
    add(_row("entity mentions", stats.mentions))
    add("")

    add("Groups")
    add("-" * 6)
    add(_row("distinct groups", stats.groups))
    share = 100.0 * stats.shared_groups / stats.groups if stats.groups else 0.0
    add(
        _row(
            f"shared groups (>= {stats.min_docs} docs)",
            f"{stats.shared_groups}  ({share:.1f}% of groups)",
        )
    )
    add(_row("singleton groups", stats.singleton_groups))
    if stats.max_group is not None:
        add(
            _row(
                "largest group",
                f"{stats.max_size} docs: {stats.max_group.label} "
                f"({stats.max_group.key.category_label})",
            )
        )
    add(
        _row(
            "mean docs per group",
            f"{stats.mean_all:.2f} (all) / {stats.mean_shared:.2f} (shared only)",
        )
    )
    add(_row("median docs per shared group", f"{stats.median_shared:g}"))
    add(_row("stdev docs per shared group", f"{stats.stdev_shared:.2f}"))
    add(_row("p90 docs per shared group", f"{stats.p90_shared:.1f}"))
    add("")

    if stats.histogram:
        add("Group size distribution (shared groups)")
        add("-" * 38)
        peak = max(count for _, count in stats.histogram)
        for size, count in stats.histogram:
            bar = "#" * max(1, round(BAR_WIDTH * count / peak))
            add(f"  {size:>3} docs  {count:>5}  {bar}")
        add("")

    if stats.top_groups:
        add("Largest groups")
        add("-" * 13)
        for position, group in enumerate(stats.top_groups, 1):
            add(_group_line(position, group))
        add("")

    add("By category (always keyed on name + category)")
    add("-" * 40)
    add(
        f"  {'category':<14}{'mentions':>9}{'distinct':>10}"
        f"{'shared':>8}{'max':>6}{'mean':>7}{'docs':>7}"
    )
    for item in stats.categories:
        add(
            f"  {item.category:<14}{item.mentions:>9}{item.distinct:>10}"
            f"{item.shared_groups:>8}{item.max_size:>6}{item.mean_shared:>7.2f}"
            f"{item.documents:>7}"
        )
    add("")

    add("Document coverage")
    add("-" * 16)
    add(
        _row(
            f"docs in >= {stats.min_docs} shared group(s)",
            stats.docs_in_shared_group,
        )
    )
    add(_row("isolated docs (all entities unique)", stats.isolated_docs))
    add(
        _row(
            "mean shared entities per doc",
            f"{stats.mean_shared_entities_per_doc:.2f}",
        )
    )
    if stats.top_docs:
        add("  top docs by shared entities")
        for doc_id, count in stats.top_docs:
            add(f"    {doc_id}  {count}")
    add("")

    add("Identical entity sets")
    add("-" * 20)
    add(_row("groups of docs with the same set", stats.identical_set_groups))
    add(_row("docs involved", stats.identical_set_docs))
    add(_row("largest identical set", stats.largest_identical_set))

    if stats.components is not None:
        add("")
        add("Connected components (docs linked by shared entities)")
        add("-" * 49)
        add(_row("components", len(stats.components)))
        add(_row("largest component", stats.components[0] if stats.components else 0))
        singles = sum(1 for size in stats.components if size == 1)
        add(_row("singleton components", singles))

    return "\n".join(lines)


def _group_payload(group: Group) -> dict[str, Any]:
    """One group as a JSON-serialisable dictionary."""
    return {
        "name": group.label,
        "category": group.key.category.value if group.key.category else None,
        "documents": group.size,
        "doc_ids": sorted(group.doc_ids),
    }


def to_payload(stats: GroupStats) -> dict[str, Any]:
    """Convert the statistics into a JSON-serialisable dictionary."""
    largest = _group_payload(stats.max_group) if stats.max_group else None
    return {
        "input": stats.input_path,
        "group_key": stats.group_key,
        "case_sensitive": stats.case_sensitive,
        "min_docs": stats.min_docs,
        "documents": stats.documents,
        "documents_with_entities": stats.documents_with_entities,
        "entity_mentions": stats.mentions,
        "groups": {
            "total": stats.groups,
            "shared": stats.shared_groups,
            "singleton": stats.singleton_groups,
            "max_size": stats.max_size,
            "largest": largest,
            "mean_all": round(stats.mean_all, 4),
            "mean_shared": round(stats.mean_shared, 4),
            "median_shared": stats.median_shared,
            "stdev_shared": round(stats.stdev_shared, 4),
            "p90_shared": round(stats.p90_shared, 4),
            "histogram": [
                {"documents": size, "groups": count} for size, count in stats.histogram
            ],
            "largest_groups": [_group_payload(group) for group in stats.top_groups],
        },
        "categories": [
            {
                "category": item.category,
                "mentions": item.mentions,
                "distinct": item.distinct,
                "shared_groups": item.shared_groups,
                "max_size": item.max_size,
                "mean_shared": round(item.mean_shared, 4),
                "documents": item.documents,
            }
            for item in stats.categories
        ],
        "document_coverage": {
            "docs_in_shared_group": stats.docs_in_shared_group,
            "isolated_docs": stats.isolated_docs,
            "mean_shared_entities_per_doc": round(
                stats.mean_shared_entities_per_doc, 4
            ),
            "top_docs": [
                {"doc_id": doc_id, "shared_entities": count}
                for doc_id, count in stats.top_docs
            ],
        },
        "identical_entity_sets": {
            "groups": stats.identical_set_groups,
            "documents": stats.identical_set_docs,
            "largest": stats.largest_identical_set,
        },
        "components": stats.components,
    }


def load_documents(path: Path) -> list[DocumentEntities]:
    """Read ``entities.json`` and validate every record."""
    if not path.is_file():
        raise FileNotFoundError(path)
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, list):
        raise TypeError("expected a JSON array of {doc_id, entities} records")
    return [DocumentEntities.model_validate(record) for record in payload]


def write_json(path: Path, stats: GroupStats) -> None:
    """Write the full statistics payload as pretty-printed JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(to_payload(stats), handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def _configure_stdio() -> None:
    """Write UTF-8 to the console so entity names are not mangled on Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")


def _at_least_two(value: str) -> int:
    """``argparse`` type for ``--min-docs``: an integer >= 2."""
    number = int(value)
    if number < 2:
        raise argparse.ArgumentTypeError("must be >= 2")
    return number


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    parser = argparse.ArgumentParser(
        prog="entity-group-stats",
        description=(
            "Group the documents of entities.json by the entities they share "
            "and report statistics over those groups."
        ),
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
        help=f"Entities JSON (default: {DEFAULT_INPUT}).",
    )
    parser.add_argument(
        "--group-by",
        choices=GROUP_BY_CHOICES,
        default="name+category",
        help=(
            "Group key: 'name+category' (default) keeps the same name under "
            "different categories apart; 'name' merges them."
        ),
    )
    parser.add_argument(
        "--case-sensitive",
        action="store_true",
        help="Do not fold case and whitespace when matching entity names.",
    )
    parser.add_argument(
        "--min-docs",
        type=_at_least_two,
        default=DEFAULT_MIN_DOCS,
        help=(
            "Documents needed for a group to count as shared "
            f"(default: {DEFAULT_MIN_DOCS})."
        ),
    )
    parser.add_argument(
        "--top",
        type=int,
        default=DEFAULT_TOP,
        help=(
            "How many largest groups and top documents to list "
            f"(default: {DEFAULT_TOP})."
        ),
    )
    parser.add_argument(
        "--json",
        type=Path,
        default=None,
        help="Optional path to write the full statistics as JSON.",
    )
    parser.add_argument(
        "--components",
        action="store_true",
        help=(
            "Also count the connected components of documents linked by "
            "shared entities."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the statistics and return a process exit code."""
    args = build_parser().parse_args(argv)
    _configure_stdio()

    try:
        documents = load_documents(args.input)
    except FileNotFoundError:
        print(f"Error: {args.input} does not exist", file=sys.stderr)
        return 1
    except (OSError, TypeError, ValueError) as exc:
        print(f"Error: cannot read {args.input}: {exc}", file=sys.stderr)
        return 1
    if not documents:
        print(f"Error: no documents in {args.input}", file=sys.stderr)
        return 1

    groups = build_groups(
        documents, group_by=args.group_by, case_sensitive=args.case_sensitive
    )
    # The per-category table is always keyed on name + category, so it stays
    # meaningful even when --group-by name merges categories.
    category_groups = build_groups(
        documents, group_by="name+category", case_sensitive=args.case_sensitive
    )
    stats = summarize(
        documents,
        groups,
        category_groups,
        input_path=str(args.input),
        group_by=args.group_by,
        case_sensitive=args.case_sensitive,
        min_docs=args.min_docs,
        top=args.top,
        components=args.components,
    )

    print(format_report(stats))
    if args.json is not None:
        try:
            write_json(args.json, stats)
        except OSError as exc:
            print(f"Error: cannot write {args.json}: {exc}", file=sys.stderr)
            return 1
    return 0


__all__ = [
    "CategoryStats",
    "EntityKey",
    "Group",
    "GroupStats",
    "build_groups",
    "build_parser",
    "format_report",
    "load_documents",
    "main",
    "normalise_name",
    "summarize",
    "to_payload",
    "write_json",
]


if __name__ == "__main__":
    raise SystemExit(main())
