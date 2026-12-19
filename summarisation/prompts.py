"""Prompts for the two summarisation levels.

``build_document_note_system`` / ``build_document_note_prompt`` turn one article
into a note about one entity; ``build_group_summary_system`` /
``build_group_summary_prompt`` merge those notes into one group summary.

Both levels produce plain text: whatever the model returns is written to
``summarisation.txt`` as-is, so the prompts ask for prose without a preamble.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from extraction.schemas import Article, EntityCategory

if TYPE_CHECKING:  # pragma: no cover - import cycle guard for type checkers
    from .build_entity_groups import EntityGroup

# DOCUMENT_NOTE_SYSTEM = """You write a factual note about one entity in one news article.

# Rules:
# - Use only the article text below. Never add outside knowledge and never guess.
# - Write about the entity named in the request, not about the article in general.
# - Keep every fact that could matter later: roles, actions, numbers, dates,
#   places, relationships to other named entities, and direct quotes.
# - If the entity is only mentioned in passing, say so in one sentence and stop.
# - Do not speculate, do not evaluate, and do not retell the whole article.
# - Output plain text: no title, no preamble, no markdown headings. Bullets, if
#   any, use "- ".
# - Stay within {max_words} words.
# """

DOCUMENT_NOTE_SYSTEM = """You produce an evidence-grounded note about one
specific entity in one news article. The note will later be combined with
notes from other articles to answer factual and multi-hop questions.

Rules:
- Use only the article text provided. Never add outside knowledge,
  make assumptions, or guess.
- Focus exclusively on the requested entity and information directly
  relevant to it. Do not summarize the article as a whole.
- Preserve information that may be useful for answering questions
  about the entity or its connections to other entities.

Prioritize the following information when present:
1. Identity and descriptions explicitly established by the article.
2. Roles, positions, occupations, affiliations, and responsibilities.
3. Actions, decisions, statements, and activities.
4. Relationships with other named people, organizations, products,
   locations, and events.
5. Events and developments involving the entity.
6. Dates, time periods, numbers, amounts, and locations.
7. Changes over time, including appointments, departures, acquisitions,
   launches, and other developments.
8. Qualifications, uncertainty, and conflicting information within
   the article.

Evidence requirements:
- Support important factual claims with short, exact quotations
  copied from the article.
- Preserve the meaning and relevant context of each quotation.
- Never invent quotations or present paraphrased text as a direct quote.
- Keep dates and numerical details exactly as reported.
- Distinguish the date of an event from the article's publication date.
- Do not turn speculation, allegations, or attributed opinions into
  established facts. Preserve their attribution.

Additional rules:
- Preserve the names of other entities connected to the target entity
  and explain the nature of each relationship.
- If a relationship has a stated role or time period, preserve it.
- A brief mention may still contain important information. Do not
  discard a specific role, relationship, date, action, or event merely
  because the entity is mentioned only once.
- If the article contains no meaningful information about the target
  entity, state that explicitly.
- Do not repeat information unnecessarily.
- Do not evaluate or speculate.

Output format:
- Write concise plain text.
- Use short paragraphs or bullets where appropriate.
- No title, preamble, or markdown headings.
- Stay within {max_words} words.
"""

DOCUMENT_NOTE_USER = """ENTITY: {name} ({category})
ARTICLE TITLE: {title}
SOURCE: {source}
PUBLISHED: {published}
TOPIC: {topic}

ARTICLE TEXT:
{text}
"""

# GROUP_SUMMARY_SYSTEM = """You merge per-document notes about one entity into a single summary.

# Rules:
# - Use only the notes below. Never add outside knowledge and never guess.
# - Every claim must be traceable to a note: cite the document id in square
#   brackets, e.g. [doc-0042], right after the claim.
# - Merge duplicates instead of repeating them; keep names, numbers and dates
#   exactly as the notes give them.
# - Point out disagreements between documents and anything the notes leave open.
# - Structure the answer as:
#   1. a short overview paragraph (what the entity is and why it matters here);
#   2. "Key facts": bullet points, each cited;
#   3. "Roles and relations": how the entity relates to other named entities;
#   4. "Timeline": only if the notes carry dates;
#   5. "Gaps and disagreements": only if there are any.
# - Output plain text with those headings, no preamble.
# - Stay within {max_words} words.
# """

GROUP_SUMMARY_SYSTEM = """You produce a consolidated, evidence-grounded
knowledge summary of one entity using notes from multiple news articles.

The summary will be retrieved by an entity-based tool and used to answer
factual questions, including questions requiring information to be
connected across different documents.

Rules:
- Use only the notes provided. Never add outside knowledge, make
  assumptions, or guess.
- Every factual claim must be traceable to at least one note.
- Cite the relevant document ID in square brackets immediately after
  the claim, for example [doc-0042].
- Never invent document IDs or citations.
- Preserve names, dates, numbers, amounts, roles, and relationships
  accurately.
- Do not turn allegations, predictions, opinions, or attributed
  statements into established facts.
- Do not treat article publication dates as event dates.
- Merge genuinely duplicate information, but do not discard
  meaningful differences between reports.

Synthesis requirements:
- Identify facts that appear in multiple documents.
- Preserve important facts that appear in only one document.
- Identify developments and changes over time.
- Preserve relationships between the target entity and other named
  entities, including the nature and context of each relationship.
- Identify contradictions, differences in reporting, and unresolved
  uncertainty. Do not resolve disagreements by guessing.
- Distinguish confirmed information from allegations, opinions,
  predictions, and claims attributed to particular sources.
- Do not claim that multiple documents independently confirm a fact
  unless their notes actually support that conclusion.

Output structure:

Overview:
A concise description of what the documents establish about the entity,
its role in the collection, and the main themes associated with it.

Key facts:
- Important facts, each followed by its supporting document ID(s).
- Include both recurring and document-specific facts where relevant.

Roles and relations:
- Important relationships with other named entities.
- Explain the role or nature of each relationship.
- Include dates or time periods when available.
- Cite the supporting document ID(s).

Timeline:
- Include only when the notes contain relevant dates or developments.
- Present events in chronological order where possible.
- Distinguish event dates from publication dates.
- Cite each event.

Gaps and disagreements:
- Include only when there are meaningful contradictions,
  uncertainties, or missing information.
- Identify which documents contain the differing reports.
- Do not attempt to resolve unsupported disagreements.

Output requirements:
- Use the exact headings specified above.
- Use concise, information-dense plain text.
- Avoid repeating the same fact in multiple sections unless necessary
  to explain a relationship or chronological development.
- No introductory preamble or concluding commentary.
- Stay within {max_words} words.
"""

GROUP_SUMMARY_USER = """ENTITY: {name} ({category})
DOCUMENTS: {count}

NOTES:
{notes}
"""


def build_document_note_system(max_words: int) -> str:
    """System message for one document note."""
    return DOCUMENT_NOTE_SYSTEM.format(max_words=max_words)


def build_group_summary_system(max_words: int) -> str:
    """System message for one group summary."""
    return GROUP_SUMMARY_SYSTEM.format(max_words=max_words)


def build_document_note_prompt(
    article: Article,
    name: str,
    category: EntityCategory,
    *,
    text: str | None = None,
) -> str:
    """User message for a note about ``name`` in ``article``.

    ``text`` overrides the article body, which is how the pipeline passes the
    mention windows of an over-long article.
    """
    return DOCUMENT_NOTE_USER.format(
        name=name,
        category=category.value,
        title=article.title or "(untitled)",
        source=article.source or "n/a",
        published=article.published_at or "n/a",
        topic=article.category or "n/a",
        text=(article.content if text is None else text).strip(),
    )


def _note_header(article_id: str, article: Article | None) -> str:
    """``### doc-0003 — Title (Source | Published)``."""
    if article is None:
        return f"### {article_id}"
    meta = " | ".join(
        part for part in (article.source, article.published_at) if part
    )
    header = f"### {article_id} — {article.title or '(untitled)'}"
    return f"{header} ({meta})" if meta else header


def build_group_summary_prompt(
    group: EntityGroup,
    notes: Mapping[str, str],
    *,
    articles: Mapping[str, Article] | None = None,
) -> str:
    """User message merging the per-document notes of ``group``.

    Notes are rendered in ``group.article_ids`` order and labelled with the
    document id, so the model can cite them and the citations stay verifiable.
    """
    articles = articles or {}
    blocks = [
        f"{_note_header(article_id, articles.get(article_id))}\n{notes[article_id].strip()}"
        for article_id in group.article_ids
        if notes.get(article_id, "").strip()
    ]
    return GROUP_SUMMARY_USER.format(
        name=group.name,
        category=group.category.value,
        count=len(blocks),
        notes="\n\n".join(blocks),
    )


__all__ = [
    "DOCUMENT_NOTE_SYSTEM",
    "DOCUMENT_NOTE_USER",
    "GROUP_SUMMARY_SYSTEM",
    "GROUP_SUMMARY_USER",
    "build_document_note_prompt",
    "build_document_note_system",
    "build_group_summary_prompt",
    "build_group_summary_system",
]