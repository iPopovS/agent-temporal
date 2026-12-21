"""Offline tests for the client-side BM25 keyword index."""

from __future__ import annotations

from pathlib import Path

import pytest

from openviking_agent.keyword_index import (
    VIKING_ROOT,
    build_index,
    cache_path,
    chunk_paragraphs,
    derive_uri,
    get_index,
    load_index,
    make_snippet,
    parse_article,
    reset_cache,
    save_index,
    tokenize,
)
from openviking_agent.keyword_search import format_hits, search_documents

HEALTH_ARTICLE = """# Ozempic linked to stomach paralysis in large study

*FOX News - Health | 2023-10-07 09:30:42 | health*

Researchers found the weight loss drugs Wegovy and Ozempic were linked to stomach paralysis.

The study, published in JAMA, followed more than 16,000 patients.
"""

TECH_ARTICLE = """# Apple defends Google search deal in court

*The Verge | Rebecca Bellan | 2023-10-02 12:00:00 | technology*

Apple executive Eddy Cue defended the Google search revenue sharing agreement.

The antitrust trial against Google continues in Washington.
"""


def _write(root: Path, category: str, name: str, text: str) -> Path:
    path = root / category / name / "article.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def _clear_index_cache():
    reset_cache()
    yield
    reset_cache()


@pytest.fixture
def corpus(tmp_path: Path) -> Path:
    root = tmp_path / "multihoprag"
    _write(root, "health", "doc-0066_ozempic", HEALTH_ARTICLE)
    _write(root, "technology", "doc-0002_apple", TECH_ARTICLE)
    return root


def test_tokenize_drops_stopwords_and_single_characters():
    assert tokenize("The Apple and the ANTITRUST trial of 2023") == [
        "apple",
        "antitrust",
        "trial",
        "2023",
    ]


def test_parse_article_splits_title_metadata_and_paragraphs():
    title, metadata, paragraphs = parse_article(HEALTH_ARTICLE)

    assert title == "Ozempic linked to stomach paralysis in large study"
    assert metadata["source"] == "FOX News - Health"
    assert metadata["category"] == "health"
    assert metadata["published_at"] == "2023-10-07 09:30:42"
    assert len(paragraphs) == 2
    assert paragraphs[0].startswith("Researchers found")


def test_chunk_paragraphs_respects_max_chars_and_splits_oversized():
    chunks = chunk_paragraphs(["a" * 30, "b" * 30, "c" * 30], max_chars=65)
    assert len(chunks) == 2
    assert all(len(chunk) <= 65 for chunk in chunks)

    split = chunk_paragraphs(["x" * 20], max_chars=8)
    assert split == ["x" * 8, "x" * 8, "x" * 4]


def test_derive_uri_maps_local_path_to_viking_uri(corpus: Path):
    path = corpus / "health" / "doc-0066_ozempic" / "article.md"
    assert derive_uri(path, corpus) == (
        f"{VIKING_ROOT}/health/doc-0066_ozempic/article.md"
    )


def test_make_snippet_centers_on_first_match():
    snippet = make_snippet(
        "a " * 200 + "stomach paralysis follows" + " b" * 200, ["paralysis"]
    )
    assert "stomach paralysis follows" in snippet
    assert snippet.startswith("…") and snippet.endswith("…")


def test_build_index_ranks_the_matching_document_first(corpus: Path):
    index = build_index(corpus)

    assert index.document_count == 2
    hits = index.search("ozempic stomach paralysis", k=3)

    assert [hit.category for hit in hits] == ["health"]
    assert hits[0].uri.endswith("health/doc-0066_ozempic/article.md")
    assert "paralysis" in hits[0].snippet.lower()
    assert hits[0].title == "Ozempic linked to stomach paralysis in large study"

    both = index.search("stomach google", k=3)
    assert len(both) == 2
    assert both[0].score > both[1].score


def test_search_filters_by_target_uri_prefix(corpus: Path):
    index = build_index(corpus)
    scoped = f"{VIKING_ROOT}/technology"

    every = index.search("paralysis antitrust", k=10)
    assert {hit.category for hit in every} == {"health", "technology"}

    filtered = index.search("paralysis antitrust", k=10, target_uri=scoped)
    assert [hit.category for hit in filtered] == ["technology"]


def test_search_rejects_non_viking_target_uri(corpus: Path):
    index = build_index(corpus)
    with pytest.raises(ValueError):
        index.search("ozempic", target_uri="data/multihoprag/health")


def test_search_honours_min_score_and_empty_queries(corpus: Path):
    index = build_index(corpus)

    assert index.search("") == []
    assert index.search("!!!") == []
    assert index.search("ozempic", k=0) == []
    assert index.search("ozempic", min_score=1e6) == []


def test_index_cache_roundtrip_and_staleness(corpus: Path, tmp_path: Path):
    cache_dir = tmp_path / "cache"
    index = build_index(corpus)
    save_index(index, cache_path(corpus, cache_dir))
    assert cache_path(corpus, cache_dir).is_file()

    reloaded = load_index(corpus, cache_dir=cache_dir)
    assert reloaded is not None
    assert len(reloaded) == len(index)
    assert (
        reloaded.search("antitrust google")[0].uri
        == index.search("antitrust google")[0].uri
    )

    _write(corpus, "business", "doc-0999_extra", TECH_ARTICLE)
    assert load_index(corpus, cache_dir=cache_dir) is None


def test_get_index_reuses_the_cached_index(corpus: Path, tmp_path: Path):
    cache_dir = tmp_path / "cache"
    first = get_index(corpus, cache_dir=cache_dir)
    second = get_index(corpus, cache_dir=cache_dir)
    assert first is second

    rebuilt = get_index(corpus, cache_dir=cache_dir, rebuild=True)
    assert rebuilt is not first
    assert len(rebuilt) == len(first)


def test_search_documents_and_format_hits(corpus: Path):
    hits = search_documents("ozempic stomach paralysis", k=5, corpus_root=corpus)
    rendered = format_hits(hits, "ozempic stomach paralysis")

    assert rendered.startswith("1. viking://resources/multihoprag/health/doc-0066")
    assert "(score " in rendered
    assert "title: Ozempic linked to stomach paralysis" in rendered
    assert "snippet:" in rendered
    assert format_hits([], "nothing").startswith("No BM25 matches")
