"""Offline tests for the entity-group summarisation pipeline (no network)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
from langchain_core.messages import AIMessage

# ``summarisation`` lives at the repo root and is not an installed package.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from extraction.schemas import Article, DocumentEntities, Entity, EntityCategory
from summarisation import main as main_module
from summarisation.build_entity_groups import (
    EntityGroup,
    build_entity_groups,
    build_index,
    select_groups,
    size_histogram,
)
from summarisation.config import Settings
from summarisation.prompts import (
    build_document_note_prompt,
    build_group_summary_prompt,
    build_group_summary_system,
)
from summarisation.summarize_groups import GroupSummarizer, SummaryError
from summarisation.utils import (
    entity_id_for,
    group_summary_path,
    individual_summary_path,
    mention_windows,
    normalise_name,
    slugify,
)


def make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    """Settings pointed at a temporary corpus and output tree."""
    base: dict[str, Any] = {
        "llm_url": "http://x/v1",
        "llm_api_key": "k",
        "model": "test",
        "entities_path": tmp_path / "entities.json",
        "articles_path": tmp_path / "articles.jsonl",
        "output_root": tmp_path / "summarisations",
        "index_path": tmp_path / "entity_index.json",
        "workers": 1,
    }
    base.update(overrides)
    return Settings(**base)


class FakeModel:
    """Minimal stand-in for a chat model: deterministic, no network."""

    def __init__(self, text: str = "A note about the entity.") -> None:
        self.text = text
        self.calls: list[list[Any]] = []

    def invoke(self, messages: list[Any]) -> AIMessage:
        self.calls.append(messages)
        return AIMessage(content=self.text)


def make_doc(doc_id: str, *entities: tuple[str, str]) -> DocumentEntities:
    """Build one document record from ``(name, category)`` pairs."""
    return DocumentEntities(
        doc_id=doc_id,
        entities=[
            Entity(name=name, category=EntityCategory[category])
            for name, category in entities
        ],
    )


@pytest.fixture
def documents() -> list[DocumentEntities]:
    """Four documents: Google in 3, iPhone in 2, one singleton."""
    return [
        make_doc("doc-0000", ("Google", "ORGANIZATION"), ("iPhone", "PRODUCT")),
        make_doc("doc-0001", ("Google", "ORGANIZATION")),
        make_doc("doc-0002", ("Google", "ORGANIZATION"), ("iPhone", "PRODUCT")),
        make_doc("doc-0003", ("Unique Corp", "ORGANIZATION")),
    ]


@pytest.fixture
def articles() -> dict[str, Article]:
    """The three articles of the Google group."""
    return {
        f"doc-000{index}": Article(
            id=f"doc-000{index}",
            title=f"Title {index}",
            content=f"Google said something in article {index}.",
            source="Example",
            published_at="2023-11-27 00:00:00",
            category="technology",
        )
        for index in range(3)
    }


def google_group(documents: list[DocumentEntities]) -> EntityGroup:
    """The ``org-google`` group of the fixture documents."""
    groups = build_entity_groups(documents, min_articles=2)
    return next(group for group in groups if group.entity_id == "org-google")


def test_slugs_and_entity_ids() -> None:
    assert normalise_name("  “New   York” ") == "new york"
    assert normalise_name("  New   York ", case_sensitive=True) == "New York"
    assert slugify("A.J. Hinch") == "a-j-hinch"
    assert slugify("!!!") == "unnamed"
    assert entity_id_for("Google", EntityCategory.ORGANIZATION) == "org-google"
    assert (
        entity_id_for("John Smith", EntityCategory.PERSON) == "person-john-smith"
    )
    assert entity_id_for("Gaza", EntityCategory.LOCATION) == "loc-gaza"
    assert entity_id_for("iPhone", EntityCategory.PRODUCT) == "product-iphone"
    assert entity_id_for("Super Bowl", EntityCategory.EVENT) == "event-super-bowl"


def test_groups_are_keyed_on_name_and_category(
    documents: list[DocumentEntities],
) -> None:
    groups = build_entity_groups(documents, min_articles=2)
    by_id = {group.entity_id: group for group in groups}

    assert set(by_id) == {"org-google", "product-iphone"}
    assert by_id["org-google"].article_ids == ("doc-0000", "doc-0001", "doc-0002")
    assert by_id["org-google"].size == 3
    assert by_id["org-google"].name == "Google"
    assert by_id["product-iphone"].article_ids == ("doc-0000", "doc-0002")
    assert size_histogram(groups) == [(2, 1), (3, 1)]


def test_singletons_are_not_groups(documents: list[DocumentEntities]) -> None:
    assert all(group.size >= 2 for group in build_entity_groups(documents))

    everything = build_entity_groups(documents, min_articles=1)
    assert {group.entity_id for group in everything} == {
        "org-google",
        "org-unique-corp",
        "product-iphone",
    }


def test_case_variants_merge_and_categories_stay_apart() -> None:
    docs = [
        make_doc("doc-0000", ("eero", "PRODUCT")),
        make_doc("doc-0001", ("Eero", "PRODUCT"), ("Apple TV", "ORGANIZATION")),
        make_doc("doc-0002", ("Apple TV+", "ORGANIZATION"), ("Apple TV", "PRODUCT")),
        make_doc("doc-0003", ("Apple TV+", "ORGANIZATION"), ("Apple TV", "PRODUCT")),
        make_doc("doc-0004", ("Apple TV", "ORGANIZATION")),
    ]

    by_id = {group.entity_id: group for group in build_entity_groups(docs)}

    assert by_id["product-eero"].article_ids == ("doc-0000", "doc-0001")
    # "Apple TV" and "Apple TV+" share a slug: the plain name keeps the id.
    assert by_id["org-apple-tv"].name == "Apple TV"
    assert by_id["org-apple-tv-2"].name == "Apple TV+"
    assert by_id["product-apple-tv"].size == 2


def test_select_groups_by_size_id_and_limit(
    documents: list[DocumentEntities],
) -> None:
    groups = build_entity_groups(documents)

    assert [group.entity_id for group in select_groups(groups, sizes=[3])] == [
        "org-google"
    ]
    assert [
        group.entity_id
        for group in select_groups(groups, entity_ids=["product-iphone"])
    ] == ["product-iphone"]
    assert len(select_groups(groups, min_articles=2, limit=1)) == 1
    assert select_groups(groups, names=["Google"]) == [google_group(documents)]


def test_index_entries_point_at_the_summary_files(
    documents: list[DocumentEntities], tmp_path: Path
) -> None:
    settings = make_settings(tmp_path)
    groups = build_entity_groups(documents)

    entry = build_index(groups, settings)["org-google"]
    assert entry["article_ids"] == ["doc-0000", "doc-0001", "doc-0002"]
    assert entry["article_count"] == 3
    assert entry["category"] == "ORGANIZATION"
    assert entry["summary_file"] is None
    assert entry["individual_summaries"] == 0

    group_file = group_summary_path(settings, "org-google")
    group_file.parent.mkdir(parents=True)
    group_file.write_text("group summary", encoding="utf-8")
    note = individual_summary_path(settings, "org-google", "doc-0000")
    note.parent.mkdir(parents=True)
    note.write_text("note", encoding="utf-8")

    refreshed = build_index(groups, settings)["org-google"]
    assert refreshed["summary_file"] == (
        "summarisations/group/org-google/summarisation.txt"
    )
    assert refreshed["individual_summaries"] == 1


def test_document_note_prompt_names_the_entity_and_article(
    articles: dict[str, Article],
) -> None:
    article = articles["doc-0000"]
    prompt = build_document_note_prompt(
        article, "Google", EntityCategory.ORGANIZATION
    )

    assert "ENTITY: Google (ORGANIZATION)" in prompt
    assert "ARTICLE TITLE: Title 0" in prompt
    assert article.content in prompt


def test_group_summary_prompt_lists_every_note(
    documents: list[DocumentEntities], articles: dict[str, Article]
) -> None:
    group = google_group(documents)
    notes = {
        article_id: f"note for {article_id}" for article_id in group.article_ids
    }

    prompt = build_group_summary_prompt(group, notes, articles=articles)

    assert "ENTITY: Google (ORGANIZATION)" in prompt
    assert "DOCUMENTS: 3" in prompt
    for article_id in group.article_ids:
        assert f"### {article_id} — Title" in prompt
        assert f"note for {article_id}" in prompt
    assert "[doc-0042]" in build_group_summary_system(600)


def test_mention_windows_keep_the_matching_sentences() -> None:
    text = "Intro. Google is huge. Other. Apple is not. Google again."

    windows = mention_windows(text, "google")

    assert len(windows) == 2
    assert all("Google" in window for window in windows)


def write_corpus(
    tmp_path: Path,
    documents: list[DocumentEntities],
    articles: dict[str, Article],
) -> tuple[Path, Path]:
    """Write the two corpus files the CLI reads."""
    entities = tmp_path / "entities.json"
    entities.write_text(
        json.dumps(
            [document.model_dump(mode="json") for document in documents],
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    articles_path = tmp_path / "articles.jsonl"
    articles_path.write_text(
        "\n".join(
            article.model_dump_json() for article in articles.values()
        )
        + "\n",
        encoding="utf-8",
    )
    return entities, articles_path


def cli_args(
    tmp_path: Path,
    entities: Path,
    articles_path: Path,
    *extra: str,
) -> list[str]:
    """CLI arguments pointing every path at ``tmp_path``."""
    return [
        *extra,
        "--entities",
        str(entities),
        "--articles",
        str(articles_path),
        "--output-dir",
        str(tmp_path / "summarisations"),
        "--index",
        str(tmp_path / "entity_index.json"),
    ]


def test_summarizer_writes_notes_then_the_group_summary(
    documents: list[DocumentEntities],
    articles: dict[str, Article],
    tmp_path: Path,
) -> None:
    settings = make_settings(tmp_path)
    model = FakeModel("Google matters.")
    summarizer = GroupSummarizer(settings, model=model, articles=articles)
    group = google_group(documents)

    report = summarizer.run([group])

    assert report.ok
    assert (report.documents_written, report.groups_written) == (3, 1)
    note = individual_summary_path(settings, "org-google", "doc-0000")
    assert note.read_text(encoding="utf-8") == "Google matters.\n"
    summary = group_summary_path(settings, "org-google")
    assert summary.read_text(encoding="utf-8") == "Google matters.\n"
    assert len(model.calls) == 4

    second = summarizer.run([group])

    assert (second.documents_written, second.documents_skipped) == (0, 3)
    assert (second.groups_written, second.groups_skipped) == (0, 1)
    assert len(model.calls) == 4


def test_force_rewrites_existing_summaries(
    documents: list[DocumentEntities],
    articles: dict[str, Article],
    tmp_path: Path,
) -> None:
    settings = make_settings(tmp_path)
    model = FakeModel()
    summarizer = GroupSummarizer(settings, model=model, articles=articles)
    group = google_group(documents)
    summarizer.run([group])
    calls = len(model.calls)

    report = summarizer.run([group], force=True)

    assert (report.documents_written, report.groups_written) == (3, 1)
    assert len(model.calls) == calls + 4


def test_missing_article_is_reported_not_fatal(
    documents: list[DocumentEntities], tmp_path: Path
) -> None:
    settings = make_settings(tmp_path)

    report = GroupSummarizer(
        settings, model=FakeModel(), articles={}
    ).run([google_group(documents)])

    assert not report.ok
    assert report.documents_written == 0
    assert any(
        "not in the article corpus" in failure for failure in report.failures
    )
    assert any(
        failure.startswith("org-google: no note for")
        for failure in report.failures
    )


def test_empty_reply_raises_summary_error(
    documents: list[DocumentEntities],
    articles: dict[str, Article],
    tmp_path: Path,
) -> None:
    summarizer = GroupSummarizer(
        make_settings(tmp_path), model=FakeModel("   "), articles=articles
    )

    with pytest.raises(SummaryError):
        summarizer.summarise_document(
            google_group(documents), articles["doc-0000"]
        )


def test_long_articles_are_reduced_to_mention_windows(
    documents: list[DocumentEntities], tmp_path: Path
) -> None:
    settings = make_settings(tmp_path, max_document_chars=100)
    model = FakeModel()
    summarizer = GroupSummarizer(settings, model=model, articles={})
    article = Article(
        id="doc-0000",
        title="Long",
        content="pad " * 200 + "Google is here. " + "pad " * 200,
    )

    summarizer.summarise_document(google_group(documents), article)

    prompt = model.calls[0][1].content
    assert "only the passages that mention Google" in prompt
    assert "Google is here." in prompt
    assert len(prompt) < len(article.content)


def test_main_dry_run_writes_the_index_and_no_summaries(
    documents: list[DocumentEntities],
    articles: dict[str, Article],
    tmp_path: Path,
) -> None:
    entities, articles_path = write_corpus(tmp_path, documents, articles)

    code = main_module.main(
        cli_args(
            tmp_path, entities, articles_path, "--group-size", "3", "--dry-run"
        )
    )

    assert code == 0
    index = json.loads(
        (tmp_path / "entity_index.json").read_text(encoding="utf-8")
    )
    assert set(index) == {"org-google", "product-iphone"}
    assert index["org-google"]["article_count"] == 3
    assert index["org-google"]["summary_file"] is None
    assert not (tmp_path / "summarisations").exists()


def test_main_requires_a_selection(
    documents: list[DocumentEntities],
    articles: dict[str, Article],
    tmp_path: Path,
) -> None:
    entities, articles_path = write_corpus(tmp_path, documents, articles)

    code = main_module.main(cli_args(tmp_path, entities, articles_path))

    assert code == 1
    # Nothing is written and no model is called before a selector is given.
    assert not (tmp_path / "entity_index.json").exists()
    assert not (tmp_path / "summarisations").exists()

    # --min-articles on its own is a valid selection.
    accepted = main_module.main(
        cli_args(
            tmp_path, entities, articles_path, "--min-articles", "2", "--dry-run"
        )
    )
    assert accepted == 0
    assert (tmp_path / "entity_index.json").is_file()


def test_main_summarises_the_selected_group(
    documents: list[DocumentEntities],
    articles: dict[str, Article],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entities, articles_path = write_corpus(tmp_path, documents, articles)
    model = FakeModel("Merged summary.")
    monkeypatch.setattr(
        "summarisation.summarize_groups.make_model", lambda settings: model
    )

    code = main_module.main(
        cli_args(tmp_path, entities, articles_path, "--group-size", "3")
    )

    assert code == 0
    settings = make_settings(tmp_path)
    summary = group_summary_path(settings, "org-google")
    assert summary.read_text(encoding="utf-8") == "Merged summary.\n"

    index = json.loads(
        (tmp_path / "entity_index.json").read_text(encoding="utf-8")
    )
    assert index["org-google"]["summary_file"] == (
        "summarisations/group/org-google/summarisation.txt"
    )
    assert index["org-google"]["individual_summaries"] == 3
    assert index["product-iphone"]["summary_file"] is None