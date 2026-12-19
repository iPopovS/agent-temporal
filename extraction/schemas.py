"""Pydantic contracts for the extraction pipeline.

``ExtractionResponse`` is what the model must return for one article;
``DocumentEntities`` is one record in the output file; ``Article`` is one line
of ``data/articles.jsonl``.
"""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class EntityCategory(str, Enum):
    """The fixed set of categories the extractor looks for."""

    PERSON = "PERSON"
    ORGANIZATION = "ORGANIZATION"
    LOCATION = "LOCATION"
    PRODUCT = "PRODUCT"
    EVENT = "EVENT"


class Entity(BaseModel):
    """One extracted entity."""

    model_config = ConfigDict(extra="ignore")

    name: str = Field(description="Entity name as written in the article.")
    category: EntityCategory = Field(description="One of the five categories.")


class ExtractionResponse(BaseModel):
    """What the model returns for a single article.

    The document id is deliberately absent: the model must not invent it, the
    pipeline attaches it from the input record.
    """

    model_config = ConfigDict(extra="ignore")

    entities: list[Entity] = Field(
        default_factory=list,
        description="Every entity found in the article; empty if there are none.",
    )


class DocumentEntities(BaseModel):
    """One record in the output file: ``{"doc_id": ..., "entities": [...]}``."""

    doc_id: str
    entities: list[Entity] = Field(default_factory=list)


class Article(BaseModel):
    """One line of ``data/articles.jsonl`` (unknown fields are ignored)."""

    model_config = ConfigDict(extra="ignore")

    id: str
    title: str = ""
    content: str = ""
    source: str = ""
    author: str = ""
    published_at: str = ""
    category: str = ""


__all__ = [
    "Article",
    "DocumentEntities",
    "Entity",
    "EntityCategory",
    "ExtractionResponse",
]
