"""Extract entities from every article into one JSON file.

Coordinates the pipeline: load ``data/articles.jsonl``, send each article to the
LLM, validate the entities, and write a JSON array of ``{doc_id, entities}``.

    uv run python extraction/main.py --limit 3
    uv run python extraction/main.py
    uv run python -m extraction.main --input data/articles.jsonl --output data/entities.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

# Allow ``python extraction/main.py`` (script) as well as ``python -m extraction.main``
# (module): as a script there is no package context, so set one up explicitly.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = "extraction"

from .extractor import ArticleExtractor, ExtractionError
from .schemas import Article, DocumentEntities, EntityCategory
from .settings import REPO_ROOT, Settings, get_settings
from .validator import ValidationReport, validate_entities

PROGRESS_EVERY = 25


def _configure_stdio() -> None:
    """Write UTF-8 to the console so article text is not mangled on Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")


def load_articles(path: Path, limit: int = 0) -> list[Article]:
    """Read ``articles.jsonl`` into ``Article`` objects (optionally the first N)."""
    if not path.is_file():
        raise FileNotFoundError(path)
    articles: list[Article] = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            articles.append(Article.model_validate(json.loads(line)))
            if limit and len(articles) >= limit:
                break
    return articles


def _process(
    article: Article,
    extractor: ArticleExtractor,
    max_entities: int,
) -> tuple[DocumentEntities | None, ValidationReport | None, str | None]:
    """Extract and validate one article; return a record, a report or an error."""
    try:
        response = extractor.extract(article)
    except ExtractionError as exc:
        return None, None, f"{article.id}: {exc}"
    report = validate_entities(
        article.id, response.entities, article.content, max_entities=max_entities
    )
    record = DocumentEntities(doc_id=article.id, entities=report.entities)
    return record, report, None


def extract_all(
    articles: list[Article],
    settings: Settings,
    extractor: ArticleExtractor,
) -> tuple[list[DocumentEntities], list[ValidationReport], list[str]]:
    """Process every article (in parallel when ``workers > 1``), preserving order."""
    records: list[DocumentEntities] = []
    reports: list[ValidationReport] = []
    failures: list[str] = []
    total = len(articles)

    def work(article: Article) -> tuple[DocumentEntities | None, Any, Any]:
        return _process(article, extractor, settings.max_entities_per_doc)

    workers = max(1, settings.workers)
    pool: ThreadPoolExecutor | None = None
    if workers == 1:
        results = map(work, articles)
    else:
        pool = ThreadPoolExecutor(max_workers=workers)
        results = pool.map(work, articles)

    try:
        for index, (record, report, failure) in enumerate(results, 1):
            if failure is not None:
                failures.append(failure)
            else:
                records.append(record)
                reports.append(report)
            if index % PROGRESS_EVERY == 0 or index == total:
                print(f"  processed {index}/{total}", file=sys.stderr, flush=True)
    finally:
        if pool is not None:
            pool.shutdown()

    return records, reports, failures


def write_output(path: Path, records: list[DocumentEntities]) -> None:
    """Write ``records`` as a single, pretty-printed JSON array."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = [record.model_dump(mode="json") for record in records]
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def write_report(
    path: Path, reports: list[ValidationReport], failures: list[str]
) -> None:
    """Write the validation issues (and extraction failures) to a JSON file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "issues": [
            {"doc_id": report.doc_id, "issues": report.issues}
            for report in reports
            if report.issues
        ],
        "failures": failures,
    }
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def _print_summary(
    records: list[DocumentEntities],
    reports: list[ValidationReport],
    failures: list[str],
    total: int,
    elapsed: float,
) -> None:
    """Print counts per category and issue totals to stderr."""
    counts = Counter(
        entity.category.value for record in records for entity in record.entities
    )
    issues = sum(len(report.issues) for report in reports)
    print(file=sys.stderr)
    print(f"documents: {len(records)}/{total}", file=sys.stderr)
    print(f"entities:  {sum(counts.values())}", file=sys.stderr)
    for category in EntityCategory:
        print(
            f"  {category.value:<13} {counts.get(category.value, 0)}", file=sys.stderr
        )
    print(f"issues:    {issues} (soft warnings included)", file=sys.stderr)
    print(f"failures:  {len(failures)}", file=sys.stderr)
    print(f"elapsed:   {elapsed:.1f}s", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    parser = argparse.ArgumentParser(
        prog="extract-entities",
        description="Extract entities from MultiHopRAG articles into one JSON file.",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help=f"Articles JSONL (default: {REPO_ROOT / 'data' / 'articles.jsonl'}).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help=f"Output JSON (default: {REPO_ROOT / 'data' / 'entities.json'}).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Only process the first N articles (0 = all).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Parallel LLM calls (default: from settings, usually 4).",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="Optional path to write validation issues as JSON.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the extraction pipeline and return a process exit code."""
    args = build_parser().parse_args(argv)
    _configure_stdio()

    try:
        settings = get_settings()
    except RuntimeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    overrides: dict[str, Any] = {}
    if args.input is not None:
        overrides["articles_path"] = args.input
    if args.output is not None:
        overrides["output_path"] = args.output
    if args.workers is not None:
        overrides["workers"] = args.workers
    if overrides:
        settings = settings.model_copy(update=overrides)

    try:
        articles = load_articles(settings.articles_path, args.limit)
    except (OSError, ValueError) as exc:
        print(f"Error: cannot read {settings.articles_path}: {exc}", file=sys.stderr)
        return 1
    if not articles:
        print(f"Error: no articles in {settings.articles_path}", file=sys.stderr)
        return 1

    print(f"model:    {settings.model}", file=sys.stderr)
    print(f"input:    {settings.articles_path}", file=sys.stderr)
    print(f"output:   {settings.output_path}", file=sys.stderr)
    print(f"articles: {len(articles)}", file=sys.stderr)

    started = time.monotonic()
    try:
        extractor = ArticleExtractor(settings)
        records, reports, failures = extract_all(articles, settings, extractor)
    except KeyboardInterrupt:
        print("Interrupted.", file=sys.stderr)
        return 130

    try:
        write_output(settings.output_path, records)
        if args.report is not None:
            write_report(args.report, reports, failures)
    except OSError as exc:
        print(f"Error: cannot write output: {exc}", file=sys.stderr)
        return 1

    _print_summary(
        records, reports, failures, len(articles), time.monotonic() - started
    )
    for failure in failures:
        print(f"  failed: {failure}", file=sys.stderr)
    return 0 if records else 1


if __name__ == "__main__":
    raise SystemExit(main())
