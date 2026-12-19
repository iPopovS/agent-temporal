"""Checks applied to the entities the model returns.

The validator never raises: it returns the cleaned entity list plus a list of
human-readable issues. Hard problems (empty names, unknown categories,
duplicates) are fixed by dropping or merging; soft problems (a name that is not
verbatim in the article) are reported but kept, because the model may normalise
a surface form.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .schemas import Entity, EntityCategory

MAX_NAME_CHARS = 120
_WHITESPACE = re.compile(r"\s+")


@dataclass
class ValidationReport:
    """Cleaned entities for one document plus the issues found."""

    doc_id: str
    entities: list[Entity] = field(default_factory=list)
    issues: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        """True when nothing had to be dropped or flagged."""
        return not self.issues


def _normalise(name: str) -> str:
    """Collapse whitespace and strip surrounding quotes/punctuation."""
    return _WHITESPACE.sub(" ", name).strip().strip("\"'“”‘’").strip()


def _contains(article_text: str, name: str) -> bool:
    """Case-insensitive substring check on the article text."""
    return name.casefold() in article_text.casefold()


def validate_entities(
    doc_id: str,
    entities: list[Entity],
    article_text: str,
    *,
    max_entities: int = 100,
) -> ValidationReport:
    """Clean and check the entities extracted for one document."""
    report = ValidationReport(doc_id=doc_id)
    seen: dict[tuple[str, EntityCategory], str] = {}
    by_name: dict[str, EntityCategory] = {}

    for entity in entities:
        name = _normalise(entity.name)
        if not name:
            report.issues.append("dropped an entity with an empty name")
            continue
        if len(name) > MAX_NAME_CHARS:
            report.issues.append(
                f"dropped an over-long name ({len(name)} chars): {name[:60]!r}..."
            )
            continue
        if not isinstance(entity.category, EntityCategory):
            report.issues.append(f"dropped {name!r}: unknown category")
            continue

        key = (name.casefold(), entity.category)
        if key in seen:
            report.issues.append(
                f"dropped duplicate {name!r} ({entity.category.value})"
            )
            continue
        seen[key] = name

        previous = by_name.get(name.casefold())
        if previous is not None and previous is not entity.category:
            report.issues.append(
                f"{name!r} appears as both {previous.value} and {entity.category.value}"
            )
        else:
            by_name[name.casefold()] = entity.category

        if not _contains(article_text, name):
            report.issues.append(
                f"{name!r} ({entity.category.value}) is not verbatim in the article"
            )

        report.entities.append(Entity(name=name, category=entity.category))

    if max_entities > 0 and len(report.entities) > max_entities:
        dropped = len(report.entities) - max_entities
        report.issues.append(
            f"truncated {dropped} entities beyond the limit of {max_entities}"
        )
        report.entities = report.entities[:max_entities]

    return report


__all__ = ["MAX_NAME_CHARS", "ValidationReport", "validate_entities"]
