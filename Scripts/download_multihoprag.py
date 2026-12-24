"""Download MultiHopRAG from Hugging Face and build the local corpus mirror.

Writes, under ``data/``:

* ``articles.jsonl`` - the 609 articles (id, title, content, source, author,
  published_at, category, dir_name);
* ``queries.jsonl`` - the 2,556 benchmark questions with gold answers and
  evidence;
* ``multihoprag/<category>/<article_id>_<slug>/article.md`` - one directory per
  article, the Markdown mirror the agent reads.

Run it from the repo root::

    uv run python Scripts/download_multihoprag.py
    uv run python Scripts/download_multihoprag.py --limit 5
    uv run python Scripts/download_multihoprag.py --force
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = REPO_ROOT / "data"
DATASET_ID = "yixuantt/MultiHopRAG"
CORPUS_CONFIG = "corpus"
QUERIES_CONFIG = "MultiHopRAG"
SLUG_MAX_CHARS = 48


def slugify(title: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
    return slug[:SLUG_MAX_CHARS].rstrip("-")


def normalise_timestamp(value: object) -> str:
    return str(value or "").replace("T", " ").replace("+00:00", "").strip()


def load_hf_dataset(config_name: str):
    from datasets import load_dataset

    try:
        return load_dataset(DATASET_ID, config_name)
    except ValueError:
        return load_dataset(DATASET_ID)


def fetch_rows(config_name: str, limit: int | None) -> list[dict]:
    ds = load_hf_dataset(config_name)
    split = "train" if "train" in ds else next(iter(ds))
    rows = list(ds[split])
    return rows[:limit] if limit else rows


def to_article(idx: int, row: dict) -> dict:
    title = (row.get("title") or f"Untitled {idx}").strip()
    content = (row.get("body") or row.get("content") or "").strip()
    if not content:
        raise ValueError(f"Row {idx} has no content field; available: {list(row)}")
    article_id = f"doc-{idx:04d}"
    return {
        "id": article_id,
        "title": title,
        "content": content,
        "source": (row.get("source") or "").strip(),
        "author": (row.get("author") or "").strip(),
        "published_at": normalise_timestamp(row.get("published_at")),
        "category": (row.get("category") or "general").strip().lower() or "general",
        "dir_name": f"{article_id}_{slugify(title)}",
    }


def to_query(idx: int, row: dict) -> dict:
    evidence = [
        {
            key: normalise_timestamp(value) if key == "published_at" else value
            for key, value in sorted(item.items())
        }
        for item in row.get("evidence_list") or []
    ]
    return {
        "qid": f"q-{idx:04d}",
        "query": row.get("query") or "",
        "answer": row.get("answer") or "",
        "question_type": row.get("question_type") or "",
        "evidence_list": evidence,
    }


def write_jsonl(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def write_markdown_mirror(articles: list[dict], root: Path) -> None:
    for a in articles:
        directory = root / a["category"] / a["dir_name"]
        directory.mkdir(parents=True, exist_ok=True)
        bits = [
            bit.replace("|", "/")
            for bit in (a["source"], a["author"], a["published_at"], a["category"])
            if bit
        ]
        text = f"# {a['title']}\n\n*{' | '.join(bits)}*\n\n{a['content']}\n"
        (directory / "article.md").write_text(text, encoding="utf-8", newline="\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Output directory (default: data/).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Only take the first N articles/queries (smoke tests).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild even if data/articles.jsonl already exists.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    data_dir: Path = args.data_dir
    articles_path = data_dir / "articles.jsonl"
    queries_path = data_dir / "queries.jsonl"
    mirror_dir = data_dir / "multihoprag"

    if articles_path.exists() and not args.force:
        print(
            f"{articles_path} already exists; nothing to do (use --force to rebuild)."
        )
        return 0

    print(f"Downloading corpus ({CORPUS_CONFIG}) from {DATASET_ID} ...")
    corpus_rows = fetch_rows(CORPUS_CONFIG, args.limit)
    articles = [to_article(i, row) for i, row in enumerate(corpus_rows)]
    print(f"  -> {len(articles)} articles")

    print(f"Downloading queries ({QUERIES_CONFIG}) ...")
    query_rows = fetch_rows(QUERIES_CONFIG, args.limit)
    queries = [to_query(i, row) for i, row in enumerate(query_rows)]
    print(f"  -> {len(queries)} queries")

    data_dir.mkdir(parents=True, exist_ok=True)
    write_jsonl(articles_path, articles)
    write_jsonl(queries_path, queries)
    write_markdown_mirror(articles, mirror_dir)

    categories: dict[str, int] = {}
    for a in articles:
        categories[a["category"]] = categories.get(a["category"], 0) + 1
    question_types: dict[str, int] = {}
    for q in queries:
        question_types[q["question_type"]] = (
            question_types.get(q["question_type"], 0) + 1
        )

    print(f"\nSaved {len(articles)} articles -> {articles_path}")
    print(f"Saved {len(queries)} queries -> {queries_path}")
    print(f"Markdown mirror -> {mirror_dir}")
    print(f"  categories: {categories}")
    print(f"  question types: {question_types}")
    return 0


__all__ = [
    "build_parser",
    "fetch_rows",
    "load_hf_dataset",
    "main",
    "normalise_timestamp",
    "slugify",
    "to_article",
    "to_query",
    "write_jsonl",
    "write_markdown_mirror",
]


if __name__ == "__main__":
    raise SystemExit(main())
