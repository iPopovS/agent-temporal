"""Offline tests for the entity-group statistics script (no network, no data)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

# ``Scripts`` lives at the repo root and is not an installed package.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from extraction.schemas import DocumentEntities, Entity, EntityCategory
from Scripts import entity_group_stats as stats_module
from Scripts.entity_group_stats import (
    EntityKey,
    GroupStats,
    build_groups,
    format_report,
    load_documents,
    main,
    normalise_name,
    summarize,
    to_payload,
)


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
    """Five documents whose entity sharing is easy to count by hand."""
    return [
        make_doc(
            "doc-0000",
            ("Google", "ORGANIZATION"),
            ("Apple", "ORGANIZATION"),
            ("iPhone", "PRODUCT"),
        ),
        make_doc("doc-0001", ("Google", "ORGANIZATION"), ("Apple", "ORGANIZATION")),
        make_doc("doc-0002", ("Google", "ORGANIZATION"), ("Pixel", "PRODUCT")),
        make_doc("doc-0003", ("Apple", "ORGANIZATION"), ("iPhone", "PRODUCT")),
        make_doc("doc-0004", ("Unique Corp", "ORGANIZATION")),
    ]


def compute(
    documents: list[DocumentEntities],
    *,
    group_by: str = "name+category",
    case_sensitive: bool = False,
    min_docs: int = 2,
    top: int = 10,
    components: bool = False,
) -> GroupStats:
    """Run grouping and summarising exactly the way the CLI does."""
    groups = build_groups(documents, group_by=group_by, case_sensitive=case_sensitive)
    category_groups = build_groups(
        documents, group_by="name+category", case_sensitive=case_sensitive
    )
    return summarize(
        documents,
        groups,
        category_groups,
        group_by=group_by,
        case_sensitive=case_sensitive,
        min_docs=min_docs,
        top=top,
        components=components,
    )


def test_normalise_name_collapses_whitespace_and_quotes() -> None:
    assert normalise_name("  “New   York” ") == "new york"
    assert normalise_name("  New   York ", case_sensitive=True) == "New York"


def test_groups_are_keyed_on_name_and_category(
    documents: list[DocumentEntities],
) -> None:
    groups = build_groups(documents)
    key = EntityKey(name="google", category=EntityCategory.ORGANIZATION)

    assert groups[key].doc_ids == {"doc-0000", "doc-0001", "doc-0002"}
    assert groups[key].size == 3
    assert groups[key].label == "Google"
    assert len(groups) == 5


def test_group_by_name_merges_categories() -> None:
    mixed = [
        make_doc("doc-0000", ("Amazon", "ORGANIZATION")),
        make_doc("doc-0001", ("Amazon", "PRODUCT")),
    ]

    by_pair = build_groups(mixed)
    assert len(by_pair) == 2
    assert {group.size for group in by_pair.values()} == {1}

    by_name = build_groups(mixed, group_by="name")
    assert len(by_name) == 1
    group = next(iter(by_name.values()))
    assert group.doc_ids == {"doc-0000", "doc-0001"}
    assert group.key.category is None
    assert group.key.category_label == "ANY"


def test_case_insensitive_grouping_merges_variants() -> None:
    variants = [
        make_doc("doc-0000", ("Eero", "PRODUCT")),
        make_doc("doc-0001", ("eero", "PRODUCT")),
    ]

    assert len(build_groups(variants)) == 1
    assert len(build_groups(variants, case_sensitive=True)) == 2


def test_unknown_group_by_is_rejected() -> None:
    with pytest.raises(ValueError, match="Unknown group_by"):
        build_groups([], group_by="category")


def test_summarize_separates_shared_and_singleton_groups(
    documents: list[DocumentEntities],
) -> None:
    stats = compute(documents)

    assert stats.documents == 5
    assert stats.documents_with_entities == 5
    assert stats.mentions == 10
    assert stats.groups == 5
    assert stats.shared_groups == 3
    assert stats.singleton_groups == 2
    assert stats.max_size == 3
    assert stats.max_group is not None
    assert stats.max_group.label == "Google"
    assert stats.mean_all == pytest.approx(2.0)
    assert stats.mean_shared == pytest.approx(8 / 3)
    assert stats.median_shared == 3
    assert stats.histogram == [(2, 1), (3, 2)]
    assert stats.p90_shared == pytest.approx(3.0)


def test_summarize_breaks_down_categories_in_a_fixed_order(
    documents: list[DocumentEntities],
) -> None:
    stats = compute(documents)

    assert [item.category for item in stats.categories] == [
        category.value for category in EntityCategory
    ]
    by_category = {item.category: item for item in stats.categories}

    organization = by_category["ORGANIZATION"]
    assert organization.mentions == 7
    assert organization.distinct == 3
    assert organization.shared_groups == 2
    assert organization.max_size == 3
    assert organization.mean_shared == pytest.approx(3.0)
    # doc-0004 only holds the singleton "Unique Corp", and still counts here.
    assert organization.documents == 5

    product = by_category["PRODUCT"]
    assert (product.mentions, product.distinct, product.shared_groups) == (3, 2, 1)
    assert (product.max_size, product.documents) == (2, 3)

    person = by_category["PERSON"]
    assert (person.mentions, person.distinct, person.shared_groups) == (0, 0, 0)


def test_summarize_reports_document_coverage(
    documents: list[DocumentEntities],
) -> None:
    stats = compute(documents)

    assert stats.docs_in_shared_group == 4
    assert stats.isolated_docs == 1
    assert stats.mean_shared_entities_per_doc == pytest.approx(1.6)
    assert stats.top_docs[0] == ("doc-0000", 3)


def test_min_docs_raises_the_shared_threshold(
    documents: list[DocumentEntities],
) -> None:
    stats = compute(documents, min_docs=3)

    assert stats.shared_groups == 2
    assert stats.singleton_groups == 3
    assert stats.mean_shared_entities_per_doc == pytest.approx(1.2)


def test_identical_entity_sets_are_counted() -> None:
    twins = [
        make_doc("doc-0000", ("Google", "ORGANIZATION")),
        make_doc("doc-0001", ("Google", "ORGANIZATION")),
    ]

    stats = compute(twins)
    assert stats.identical_set_groups == 1
    assert stats.identical_set_docs == 2
    assert stats.largest_identical_set == 2

    distinct = compute(twins + [make_doc("doc-0002", ("Apple", "ORGANIZATION"))])
    assert distinct.identical_set_groups == 1
    assert distinct.largest_identical_set == 2


def test_components_are_opt_in(documents: list[DocumentEntities]) -> None:
    assert compute(documents).components is None

    assert compute(documents, components=True).components == [4, 1]


def test_top_limits_both_rankings(documents: list[DocumentEntities]) -> None:
    stats = compute(documents, top=1)

    assert len(stats.top_groups) == 1
    assert len(stats.top_docs) == 1


def test_format_report_contains_the_headline_numbers(
    documents: list[DocumentEntities],
) -> None:
    report = format_report(compute(documents))

    assert report.startswith("Entity group statistics")
    assert "3  (60.0% of groups)" in report
    assert "3 docs: Google (ORGANIZATION)" in report
    assert "Identical entity sets" in report
    assert "doc-0000" in report
    assert "Connected components" not in report

    with_components = format_report(compute(documents, components=True))
    assert "Connected components" in with_components
    assert "largest component" in with_components


def test_payload_is_json_serialisable(documents: list[DocumentEntities]) -> None:
    payload = to_payload(compute(documents, components=True))

    json.dumps(payload)
    assert payload["group_key"] == "name+category"
    assert payload["entity_mentions"] == 10
    assert payload["groups"]["shared"] == 3
    assert payload["groups"]["largest"]["name"] == "Google"
    assert payload["groups"]["largest"]["documents"] == 3
    assert payload["components"] == [4, 1]
    assert next(item["category"] for item in payload["categories"]) == "PERSON"


def test_load_documents_validates_the_records(
    tmp_path: Path, documents: list[DocumentEntities]
) -> None:
    path = tmp_path / "entities.json"
    path.write_text(
        json.dumps([record.model_dump(mode="json") for record in documents]),
        encoding="utf-8",
    )

    assert load_documents(path) == documents

    path.write_text("{}", encoding="utf-8")
    with pytest.raises(TypeError):
        load_documents(path)


def test_main_writes_json_and_returns_zero(
    tmp_path: Path,
    documents: list[DocumentEntities],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(stats_module, "_configure_stdio", lambda: None)
    source = tmp_path / "entities.json"
    source.write_text(
        json.dumps([record.model_dump(mode="json") for record in documents]),
        encoding="utf-8",
    )
    target = tmp_path / "out" / "groups.json"

    code = main(["--input", str(source), "--json", str(target), "--group-by", "name"])

    assert code == 0
    payload = json.loads(target.read_text(encoding="utf-8"))
    assert payload["group_key"] == "name"
    assert payload["groups"]["shared"] == 3
    assert payload["components"] is None


def test_main_returns_one_for_a_missing_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(stats_module, "_configure_stdio", lambda: None)

    assert main(["--input", str(tmp_path / "missing.json")]) == 1
