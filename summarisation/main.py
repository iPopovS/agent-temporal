"""Summarise entity groups: one note per document, then one summary per group.

    uv run python summarisation/main.py --group-size 17
    uv run python summarisation/main.py --group-size 17 --dry-run
    uv run python summarisation/main.py --entity-id org-google --force
    uv run python summarisation/main.py --index-only

``--group-size`` selects the groups that appear in exactly N documents, which
is how the size-by-size batches are built (17, then 16, then 15, ...).
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

# Allow ``python summarisation/main.py`` (script) as well as
# ``python -m summarisation.main`` (module): as a script there is no package
# context, so set one up explicitly.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = "summarisation"

from extraction.schemas import EntityCategory

from .build_entity_groups import (
    EntityGroup,
    build_entity_groups,
    select_groups,
    write_index,
)
from .config import Settings, get_settings
from .summarize_groups import GroupSummarizer, SummaryReport
from .utils import (
    configure_stdio,
    format_group_line,
    group_summary_path,
    has_summary,
    individual_summary_path,
    load_articles,
    load_documents,
)

PLAN_SAMPLE = 10


def _settings_from_args(args: argparse.Namespace) -> Settings:
    """Read the settings and apply the path/worker overrides of the CLI."""
    settings = get_settings()
    overrides: dict[str, Any] = {}
    if args.entities is not None:
        overrides["entities_path"] = args.entities
    if args.articles is not None:
        overrides["articles_path"] = args.articles
    if args.output_dir is not None:
        overrides["output_root"] = args.output_dir
    if args.index is not None:
        overrides["index_path"] = args.index
    if args.workers is not None:
        overrides["workers"] = args.workers
    return settings.model_copy(update=overrides) if overrides else settings


def pending_counts(
    groups: Sequence[EntityGroup], settings: Settings, *, force: bool
) -> tuple[int, int]:
    """How many notes and how many group summaries are still to write."""
    pending_notes = 0
    pending_groups = 0
    for group in groups:
        for article_id in group.article_ids:
            path = individual_summary_path(
                settings, group.entity_id, article_id
            )
            if force or not has_summary(path):
                pending_notes += 1
        if force or not has_summary(
            group_summary_path(settings, group.entity_id)
        ):
            pending_groups += 1
    return pending_notes, pending_groups


def print_plan(
    groups: Sequence[EntityGroup],
    settings: Settings,
    *,
    force: bool,
    sample: int = PLAN_SAMPLE,
) -> tuple[int, int]:
    """Describe the work ahead on stderr; return the pending counts."""
    documents = sum(group.size for group in groups)
    pending_notes, pending_groups = pending_counts(
        groups, settings, force=force
    )
    print(f"groups:    {len(groups)}", file=sys.stderr)
    print(
        f"documents: {documents} ({pending_notes} notes to write)",
        file=sys.stderr,
    )
    print(
        f"summaries: {pending_groups} group summaries to write", file=sys.stderr
    )
    print("selected:", file=sys.stderr)
    for group in groups[: max(0, sample)]:
        print(format_group_line(group), file=sys.stderr)
    if len(groups) > sample:
        print(f"  ... and {len(groups) - sample} more", file=sys.stderr)
    return pending_notes, pending_groups


def print_report(report: SummaryReport) -> None:
    """Print the run totals, and every failure, to stderr."""
    print(file=sys.stderr)
    print(f"groups:    {report.groups}", file=sys.stderr)
    print(
        f"notes:     {report.documents_written} written, "
        f"{report.documents_skipped} skipped",
        file=sys.stderr,
    )
    print(
        f"summaries: {report.groups_written} written, "
        f"{report.groups_skipped} skipped",
        file=sys.stderr,
    )
    print(f"failures:  {len(report.failures)}", file=sys.stderr)
    print(f"elapsed:   {report.elapsed:.1f}s", file=sys.stderr)
    for failure in report.failures:
        print(f"  failed: {failure}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    parser = argparse.ArgumentParser(
        prog="summarise-entity-groups",
        description=(
            "Summarise the documents of an entity group relative to the "
            "entity, then summarise the group from those notes."
        ),
    )
    parser.add_argument(
        "--group-size",
        type=int,
        action="append",
        default=None,
        metavar="N",
        help="Process groups appearing in exactly N documents (repeatable).",
    )
    parser.add_argument(
        "--entity-id",
        action="append",
        default=None,
        metavar="ID",
        help="Process one entity id, e.g. org-google (repeatable).",
    )
    parser.add_argument(
        "--name",
        action="append",
        default=None,
        metavar="TEXT",
        help="Process groups whose entity name matches (repeatable).",
    )
    parser.add_argument(
        "--category",
        action="append",
        default=None,
        choices=[category.value for category in EntityCategory],
        help="Only groups of this category (repeatable).",
    )
    parser.add_argument(
        "--min-articles",
        type=int,
        default=None,
        help="Only groups with at least N documents (default: all).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Process at most N groups (0 = all).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Parallel LLM calls (default: from settings, usually 4).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rewrite summaries that already exist.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be done and stop before any model call.",
    )
    parser.add_argument(
        "--index-only",
        action="store_true",
        help="Only (re)build data/entity_index.json.",
    )
    parser.add_argument(
        "--entities",
        type=Path,
        default=None,
        help="Entities JSON (default: data/entities.json).",
    )
    parser.add_argument(
        "--articles",
        type=Path,
        default=None,
        help="Articles JSONL (default: data/articles.jsonl).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Summaries root (default: data/summarisations).",
    )
    parser.add_argument(
        "--index",
        type=Path,
        default=None,
        help="Entity index path (default: data/entity_index.json).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the summarisation pipeline and return a process exit code."""
    args = build_parser().parse_args(argv)
    configure_stdio()
    settings = _settings_from_args(args)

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

    has_selector = any(
        (
            args.group_size,
            args.entity_id,
            args.name,
            args.category,
            args.min_articles,
        )
    )
    if not args.index_only and not has_selector:
        print(
            "Error: no groups selected. Use --group-size, --entity-id, --name, "
            "--category or --min-articles (or --index-only).",
            file=sys.stderr,
        )
        return 1

    # The index is cheap to rebuild and doubles as a progress report, so it is
    # refreshed before and after every run.
    write_index(settings, groups)

    print(f"entities:  {settings.entities_path}", file=sys.stderr)
    print(
        f"index:     {settings.index_path} ({len(groups)} groups)",
        file=sys.stderr,
    )
    if args.index_only:
        return 0

    selected = select_groups(
        groups,
        sizes=args.group_size,
        entity_ids=args.entity_id,
        names=args.name,
        categories=[EntityCategory[value] for value in args.category or ()],
        min_articles=args.min_articles,
        limit=args.limit,
    )
    if not selected:
        print(
            "Error: no groups matched the selection. Check the available sizes "
            "with: uv run python summarisation/build_entity_groups.py "
            "--print-sizes --no-index",
            file=sys.stderr,
        )
        return 1

    print(f"articles:  {settings.articles_path}", file=sys.stderr)
    print(f"output:    {settings.output_root}", file=sys.stderr)
    pending_notes, pending_groups = print_plan(
        selected, settings, force=args.force
    )
    if args.dry_run:
        return 0
    if pending_notes == 0 and pending_groups == 0:
        print(
            "Nothing to do: every summary already exists (use --force to "
            "rewrite).",
            file=sys.stderr,
        )
        return 0

    try:
        articles = load_articles(settings.articles_path)
    except FileNotFoundError:
        print(f"Error: {settings.articles_path} does not exist", file=sys.stderr)
        return 1
    except (OSError, ValueError) as exc:
        print(
            f"Error: cannot read {settings.articles_path}: {exc}", file=sys.stderr
        )
        return 1

    try:
        summarizer = GroupSummarizer(settings, articles=articles)
    except RuntimeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    try:
        report = summarizer.run(selected, force=args.force)
    except KeyboardInterrupt:
        print("Interrupted.", file=sys.stderr)
        return 130

    write_index(settings, groups)
    print_report(report)
    return 0 if report.ok else 1


__all__ = [
    "build_parser",
    "main",
    "pending_counts",
    "print_plan",
    "print_report",
]


if __name__ == "__main__":
    raise SystemExit(main())