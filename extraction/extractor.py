"""Send one article to the LLM and parse the entities it returns.

The model is an OpenAI-compatible chat model built from ``LLM_URL`` /
``LLM_API_KEY`` / ``MODEL`` (the same variables the agent uses). Structured
output is requested in three progressively more tolerant ways, because routers
in front of OpenRouter do not all support the strict ``json_schema`` mode:

1. ``with_structured_output(..., method="json_schema")``
2. ``with_structured_output(..., method="function_calling")``
3. a plain chat call whose text is parsed as JSON (fences stripped)

A parse failure gets one repair attempt before the article is reported as
failed.
"""

from __future__ import annotations

import json
import re
from typing import Any

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI

from .prompts import build_system_prompt, build_user_prompt
from .schemas import Article, ExtractionResponse
from .settings import Settings

# ```json ... ``` or ``` ... ``` around the payload.
_FENCE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.DOTALL)
# The first {...} block, for models that wrap JSON in prose.
_OBJECT = re.compile(r"\{.*\}", re.DOTALL)

REPAIR_PROMPT = (
    "Your previous reply could not be parsed. Reply with JSON only, matching "
    '{"entities": [{"name": "...", "category": "..."}]}, and nothing else.'
)


class ExtractionError(RuntimeError):
    """Raised when the model's reply cannot be turned into entities."""


def make_model(settings: Settings) -> ChatOpenAI:
    """Build the chat model from the configured endpoint."""
    return ChatOpenAI(
        model=settings.model,
        base_url=settings.llm_url,
        api_key=settings.llm_api_key,
        temperature=settings.temperature,
        timeout=settings.request_timeout,
        max_retries=settings.max_retries,
        # The router forwards to OpenRouter, where "none" disables thinking.
        extra_body={"reasoning_effort": "none"},
    )


def parse_response(text: str) -> ExtractionResponse:
    """Parse a model reply into ``ExtractionResponse``, tolerating fences/prose."""
    candidate = text.strip()
    fenced = _FENCE.match(candidate)
    if fenced:
        candidate = fenced.group(1)
    try:
        payload: Any = json.loads(candidate)
    except json.JSONDecodeError:
        block = _OBJECT.search(candidate)
        if block is None:
            raise ExtractionError(f"no JSON object in reply: {text[:200]!r}") from None
        try:
            payload = json.loads(block.group(0))
        except json.JSONDecodeError as exc:
            raise ExtractionError(f"invalid JSON in reply: {exc}") from exc
    if isinstance(payload, list):
        payload = {"entities": payload}
    if not isinstance(payload, dict):
        raise ExtractionError(f"unexpected JSON payload: {type(payload).__name__}")
    return ExtractionResponse.model_validate(payload)


class ArticleExtractor:
    """Extract entities from articles with one model call per article."""

    def __init__(
        self,
        settings: Settings,
        model: BaseChatModel | None = None,
    ) -> None:
        self.settings = settings
        self.model = model or make_model(settings)
        self.system_prompt = build_system_prompt()

    # -- public API --------------------------------------------------------
    def extract(self, article: Article) -> ExtractionResponse:
        """Return the entities found in ``article``."""
        messages = [
            SystemMessage(content=self.system_prompt),
            HumanMessage(content=self._user_prompt(article)),
        ]
        return self._invoke(messages)

    # -- internals ---------------------------------------------------------
    def _user_prompt(self, article: Article) -> str:
        limit = self.settings.max_article_chars
        if limit > 0 and len(article.content) > limit:
            article = article.model_copy(update={"content": article.content[:limit]})
        return build_user_prompt(article)

    def _invoke(self, messages: list[Any]) -> ExtractionResponse:
        """Try structured output, then function calling, then plain JSON."""
        for method in ("json_schema", "function_calling"):
            result = self._try_structured(method, messages)
            if result is not None:
                return result
        return self._invoke_plain(messages)

    def _try_structured(
        self, method: str, messages: list[Any]
    ) -> ExtractionResponse | None:
        """Run one structured-output attempt; ``None`` means "try the next one"."""
        try:
            structured = self.model.with_structured_output(
                ExtractionResponse, method=method
            )
            result = structured.invoke(messages)
            if isinstance(result, ExtractionResponse):
                return result
            if isinstance(result, dict):
                return ExtractionResponse.model_validate(result)
        except Exception:  # noqa: BLE001 - the router may reject the method/shape
            return None
        return None

    def _invoke_plain(self, messages: list[Any]) -> ExtractionResponse:
        """Plain chat call, parsed as JSON, with one repair attempt."""
        reply = self.model.invoke(messages)
        text = _text(reply.content)
        try:
            return parse_response(text)
        except ExtractionError:
            repair = [
                *messages,
                HumanMessage(content=text),
                HumanMessage(content=REPAIR_PROMPT),
            ]
            retry = self.model.invoke(repair)
            return parse_response(_text(retry.content))


def _text(content: Any) -> str:
    """Flatten message content (a string or content blocks) to plain text."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and isinstance(block.get("text"), str):
                parts.append(block["text"])
        return "\n".join(parts)
    return "" if content is None else str(content)


__all__ = ["ArticleExtractor", "ExtractionError", "make_model", "parse_response"]
