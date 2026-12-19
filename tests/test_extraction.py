"""Offline tests for the entity-extraction pipeline (no network)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
from langchain_core.messages import AIMessage

# ``extraction`` lives at the repo root and is not an installed package.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from extraction import main as main_module
from extraction.extractor import ArticleExtractor, ExtractionError, parse_response
from extraction.schemas import Article, Entity, EntityCategory, ExtractionResponse
from extraction.settings import Settings
from extraction.validator import validate_entities

ARTICLE = Article(
    id="doc-0000",
    title="Amazon Cyber Monday",
    content=(
        "Amazon is holding its Cyber Monday sale. "
        "Microsoft and Google were also mentioned by Jeff Bezos."
    ),
    source="Example",
    published_at="2023-11-27 00:00:00",
    category="entertainment",
)


def make_settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = {
        "llm_url": "http://x/v1",
        "llm_api_key": "k",
        "model": "test",
    }
    base.update(overrides)
    return Settings(**base)


class FakeModel:
    """Minimal stand-in for a chat model: deterministic, no network."""

    def __init__(
        self,
        *,
        response: ExtractionResponse | None = None,
        structured_raises: bool = False,
        text: str = "",
    ) -> None:
        self._response = response
        self._structured_raises = structured_raises
        self._text = text
        self.calls: list[list[Any]] = []

    def with_structured_output(self, schema: Any, method: str | None = None) -> Any:
        if self._structured_raises:
            raise RuntimeError("method not supported by this router")
        response = self._response

        class _Runnable:
            def invoke(self, messages: list[Any]) -> ExtractionResponse | None:
                return response

        return _Runnable()

    def invoke(self, messages: list[Any]) -> AIMessage:
        self.calls.append(messages)
        return AIMessage(content=self._text)


def test_entity_categories_are_the_five_expected_values() -> None:
    assert [c.value for c in EntityCategory] == [
        "PERSON",
        "ORGANIZATION",
        "LOCATION",
        "PRODUCT",
        "EVENT",
    ]


def test_extraction_response_roundtrips_to_json() -> None:
    parsed = ExtractionResponse.model_validate(
        {
            "entities": [
                {"name": "Amazon", "category": "ORGANIZATION"},
                {"name": "Cyber Monday", "category": "EVENT"},
            ]
        }
    )
    assert parsed.entities[0].category is EntityCategory.ORGANIZATION
    assert parsed.model_dump(mode="json")["entities"][1] == {
        "name": "Cyber Monday",
        "category": "EVENT",
    }


@pytest.mark.parametrize(
    "text",
    [
        '{"entities": [{"name": "A", "category": "PERSON"}]}',
        '```json\n{"entities": [{"name": "A", "category": "PERSON"}]}\n```',
        'Here you go:\n{"entities": [{"name": "A", "category": "PERSON"}]}\nDone.',
        '[{"name": "A", "category": "PERSON"}]',
    ],
)
def test_parse_response_tolerates_fences_prose_and_lists(text: str) -> None:
    assert parse_response(text).entities[0].name == "A"


def test_validator_dedupes_and_drops_empty_names() -> None:
    entities = [
        Entity(name="Amazon", category=EntityCategory.ORGANIZATION),
        Entity(name="  amazon ", category=EntityCategory.ORGANIZATION),
        Entity(name="   ", category=EntityCategory.PERSON),
    ]

    report = validate_entities("doc-0000", entities, ARTICLE.content)

    assert [entity.name for entity in report.entities] == ["Amazon"]
    assert any("duplicate" in issue for issue in report.issues)
    assert any("empty name" in issue for issue in report.issues)


def test_validator_normalises_whitespace_but_keeps_the_entity() -> None:
    report = validate_entities(
        "doc-0000",
        [Entity(name="  Jeff   Bezos ", category=EntityCategory.PERSON)],
        ARTICLE.content,
    )

    assert report.entities[0].name == "Jeff Bezos"
    assert report.ok


def test_validator_flags_names_not_verbatim_in_the_article() -> None:
    report = validate_entities(
        "doc-0000",
        [Entity(name="Tesla", category=EntityCategory.ORGANIZATION)],
        ARTICLE.content,
    )

    assert report.entities[0].name == "Tesla"  # kept, only flagged
    assert any("not verbatim" in issue for issue in report.issues)
    assert not report.ok


def test_validator_truncates_beyond_the_cap() -> None:
    entities = [
        Entity(name=f"Person {index}", category=EntityCategory.PERSON)
        for index in range(5)
    ]
    text = " ".join(entity.name for entity in entities)

    report = validate_entities("doc-0000", entities, text, max_entities=2)

    assert len(report.entities) == 2
    assert any("truncated" in issue for issue in report.issues)


def test_main_writes_the_expected_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    articles_path = tmp_path / "articles.jsonl"
    articles_path.write_text(
        json.dumps(
            {
                "id": "doc-0000",
                "title": "T",
                "content": "Amazon held a Cyber Monday sale.",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    output_path = tmp_path / "entities.json"

    class FakeExtractor:
        def __init__(self, settings: Settings) -> None:
            self.settings = settings

        def extract(self, article: Article) -> ExtractionResponse:
            return ExtractionResponse(
                entities=[
                    Entity(name="Amazon", category=EntityCategory.ORGANIZATION),
                    Entity(name="Cyber Monday", category=EntityCategory.EVENT),
                ]
            )

    monkeypatch.setattr(main_module, "ArticleExtractor", FakeExtractor)
    monkeypatch.setattr(main_module, "get_settings", lambda: make_settings(workers=1))
    monkeypatch.setattr(main_module, "_configure_stdio", lambda: None)

    code = main_module.main(
        ["--input", str(articles_path), "--output", str(output_path), "--workers", "1"]
    )

    assert code == 0
    payload = json.loads(output_path.read_text(encoding="utf-8"))
    assert payload == [
        {
            "doc_id": "doc-0000",
            "entities": [
                {"name": "Amazon", "category": "ORGANIZATION"},
                {"name": "Cyber Monday", "category": "EVENT"},
            ],
        }
    ]


def test_parse_response_rejects_non_json() -> None:
    with pytest.raises(ExtractionError):
        parse_response("there is no json in this reply")


def test_extractor_uses_structured_output_when_available() -> None:
    response = ExtractionResponse(
        entities=[Entity(name="Amazon", category=EntityCategory.ORGANIZATION)]
    )
    extractor = ArticleExtractor(make_settings(), model=FakeModel(response=response))

    result = extractor.extract(ARTICLE)

    assert result.entities == [
        Entity(name="Amazon", category=EntityCategory.ORGANIZATION)
    ]


def test_extractor_falls_back_to_plain_json() -> None:
    model = FakeModel(
        structured_raises=True,
        text='```json\n{"entities": [{"name": "Amazon", "category": "ORGANIZATION"}]}\n```',
    )
    extractor = ArticleExtractor(make_settings(), model=model)

    result = extractor.extract(ARTICLE)

    assert result.entities[0].name == "Amazon"
    assert model.calls, "the plain chat fallback should have been used"
