"""Extraction instructions sent to the model.

``CATEGORY_RULES`` is the place to put your own rules: one free-text block per
category. ``build_system_prompt`` renders them into the system message and
``build_user_prompt`` renders one article into the user message.
"""

from __future__ import annotations

from .schemas import Article, EntityCategory

# ---------------------------------------------------------------------------
# TODO: replace the placeholder text below with your own extraction rules.
# Each value is inserted verbatim under its category heading in the prompt.
# ---------------------------------------------------------------------------
CATEGORY_RULES: dict[EntityCategory, str] = {
    EntityCategory.PERSON: (
        "A named individual, either living or deceased, who is explicitly "
        "mentioned in the article. Include: public figures and politicians; "
        "business executives and entrepreneurs; athletes, coaches and sports "
        "personalities; actors, musicians, artists and other entertainers; "
        "scientists, researchers and academics; authors, journalists and other "
        "notable individuals; other explicitly named individuals relevant to "
        "the article. Exclude: anonymous individuals ('an unnamed employee'); "
        "generic references to people ('the president', 'a scientist') when "
        "their identity is not established; groups of people ('American "
        "voters'); job titles without a person's name."
    ),
    EntityCategory.ORGANIZATION: (
        "A formally identifiable organization, institution, company or "
        "organized group. Include: companies and corporations; government "
        "agencies and departments; international organizations; universities "
        "and educational institutions; nonprofit organizations and NGOs; "
        "political parties; sports clubs and teams; research institutions; "
        "media organizations and publishers; courts and other formal "
        "institutions. Exclude: informal groups without a specific "
        "organizational identity; industries and economic sectors; countries "
        "and geographical regions (classify these as LOCATION); products and "
        "brands when they refer to individual products rather than the "
        "organization itself."
    ),
    EntityCategory.LOCATION: (
        "A named geographical location or geopolitical entity. Include: "
        "countries and territories; states, provinces and regions; cities, "
        "towns and villages; neighborhoods and districts; continents; "
        "mountains, rivers, lakes and other geographical features; islands "
        "and other named geographical areas; named geographical areas "
        "involved in political or military developments. Exclude: "
        "organizations located in a particular place; buildings and "
        "individual facilities (unless a separate FACILITY category is "
        "introduced later); generic directional references ('the northern "
        "region') without a specific geographical identity; nationalities "
        "and demonyms ('American', 'French')."
    ),
    EntityCategory.PRODUCT: (
        "A specifically named commercial product or service offered by a "
        "company or organization. Include: consumer electronics and devices; "
        "software applications and commercial software products; operating "
        "systems; video games; cars and other vehicles sold as products; "
        "named product lines and product models; commercial online services "
        "and platforms; named AI products and commercial AI services. "
        "Exclude: companies and organizations (classify as ORGANIZATION); "
        "general technologies or scientific concepts (classify as TECHNOLOGY "
        "only if that category is added later); generic product descriptions "
        "('a smartphone'); unnamed services; individual features of products "
        "unless they have an established product identity."
    ),
    EntityCategory.EVENT: (
        "A specifically named occurrence, gathering, competition, ceremony "
        "or organized happening that takes place or took place at a "
        "particular time. Include: sporting competitions and tournaments; "
        "conferences and summits; award ceremonies; elections; political "
        "summits and official meetings; festivals and cultural events; "
        "product launches and named promotional events; historical events; "
        "named protests and demonstrations; court trials when they are "
        "identified as specific proceedings. Exclude: general activities "
        "('a football match'); recurring activities without a specific "
        "identifiable occurrence; general historical periods; products, "
        "organizations and locations; ordinary announcements or business "
        "developments that are not identifiable events."
    ),
}

SYSTEM_PROMPT = """You extract named entities from a single news article.

Rules that apply to every category:
- Extract only entities that are explicitly mentioned in the article text.
- Do not infer, translate, expand, merge or invent entities.
- Use the surface form exactly as it appears in the article.
- Return each entity at most once.
- If the article contains no entity of a category, return nothing for it.
- An empty list is a valid answer.

Categories and extraction rules:

{rules}

Reply with JSON only, matching this shape:
{{"entities": [{{"name": "<name>", "category": "<category>"}}]}}
where <category> is one of: {categories}.
"""


def build_system_prompt() -> str:
    """Render ``SYSTEM_PROMPT`` with the per-category rules."""
    rules = "\n\n".join(
        f"### {category.value}\n{CATEGORY_RULES[category].strip()}"
        for category in EntityCategory
    )
    categories = ", ".join(category.value for category in EntityCategory)
    return SYSTEM_PROMPT.format(rules=rules, categories=categories)


def build_user_prompt(article: Article) -> str:
    """Render one article as the user message."""
    metadata = " | ".join(
        part
        for part in (article.source, article.published_at, article.category)
        if part
    )
    return (
        f"TITLE: {article.title}\n"
        f"METADATA: {metadata or 'n/a'}\n"
        f"ARTICLE:\n{article.content}"
    )


__all__ = [
    "CATEGORY_RULES",
    "SYSTEM_PROMPT",
    "build_system_prompt",
    "build_user_prompt",
]
