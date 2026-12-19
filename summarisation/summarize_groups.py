"""Run the summarisation pipeline over selected entity groups.

Two phases per group:

1. one note per document, written to
   ``data/summarisations/individual/{entity_id}/{article_id}/summarisation.txt``;
2. one summary per group, built from those notes and written to
   ``data/summarisations/group/{entity_id}/summarisation.txt``.

A non-empty file is skipped unless ``force`` is set, so an interrupted run
resumes where it stopped and a rerun costs nothing for finished groups.
Failures never stop the run: they are collected in ``SummaryReport.failures``
and reported at the end.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI

from extraction.schemas import Article

from .build_entity_groups import EntityGroup
from .config import Settings
from .prompts import (
    build_document_note_prompt,
    build_document_note_system,
    build_group_summary_prompt,
    build_group_summary_system,
)
from .utils import (
    group_summary_path,
    has_summary,
    individual_summary_path,
    mention_windows,
    read_text,
    write_text,
)

PROGRESS_EVERY = 25


class SummaryError(RuntimeError):
    """Raised when the model returns nothing usable."""


def make_model(settings: Settings) -> ChatOpenAI:
    """Build the chat model from the configured endpoint."""
    settings.require_llm()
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


@dataclass
class SummaryReport:
    """What one run did, including everything that failed."""

    groups: int = 0
    documents_written: int = 0
    documents_skipped: int = 0
    groups_written: int = 0
    groups_skipped: int = 0
    failures: list[str] = field(default_factory=list)
    elapsed: float = 0.0

    @property
    def ok(self) -> bool:
        """True when nothing failed."""
        return not self.failures


class GroupSummarizer:
    """Summarise documents relative to an entity, then summarise the group."""

    def __init__(
        self,
        settings: Settings,
        model: BaseChatModel | None = None,
        articles: Mapping[str, Article] | None = None,
    ) -> None:
        self.settings = settings
        self.model = model or make_model(settings)
        self.articles: Mapping[str, Article] = articles or {}
        self.document_system = build_document_note_system(
            settings.max_document_note_words
        )
        self.group_system = build_group_summary_system(
            settings.max_group_summary_words
        )

    # -- one document ------------------------------------------------------
    def summarise_document(self, group: EntityGroup, article: Article) -> str:
        """Return the note about ``group.name`` in ``article``."""
        prompt = build_document_note_prompt(
            article,
            group.name,
            group.category,
            text=self._document_text(article, group.name),
        )
        return self._complete(self.document_system, prompt)

    def _document_text(self, article: Article, name: str) -> str:
        """The article body, or its mention windows when it is too long."""
        content = article.content or ""
        limit = self.settings.max_document_chars
        if limit <= 0 or len(content) <= limit:
            return content
        windows = mention_windows(content, name)
        if not windows:
            return content[:limit]
        header = (
            f"[The article is {len(content)} characters long; only the passages "
            f"that mention {name} are quoted below.]"
        )
        return f"{header}\n\n" + "\n\n".join(windows)

    # -- one group ---------------------------------------------------------
    def summarise_group(
        self, group: EntityGroup, notes: Mapping[str, str]
    ) -> str:
        """Return the summary of ``group`` built from its per-document notes."""
        prompt = build_group_summary_prompt(group, notes, articles=self.articles)
        return self._complete(self.group_system, prompt)

    def _complete(self, system: str, prompt: str) -> str:
        """One model call, returning the reply text or raising ``SummaryError``."""
        messages = [SystemMessage(content=system), HumanMessage(content=prompt)]
        reply = self.model.invoke(messages)
        text = _text(reply.content).strip()
        if not text:
            raise SummaryError("the model returned an empty summary")
        return text

    # -- the whole run -----------------------------------------------------
    def run(
        self, groups: Sequence[EntityGroup], *, force: bool = False
    ) -> SummaryReport:
        """Write every missing note and group summary; return what happened."""
        report = SummaryReport(groups=len(groups))
        started = time.monotonic()

        # Phase 1: one note per document.
        document_tasks: list[tuple[EntityGroup, str, Path]] = []
        for group in groups:
            for article_id in group.article_ids:
                path = individual_summary_path(
                    self.settings, group.entity_id, article_id
                )
                if not force and has_summary(path):
                    report.documents_skipped += 1
                    continue
                document_tasks.append((group, article_id, path))

        total = len(document_tasks)
        if total:
            print(f"  notes: {total} to write", file=sys.stderr, flush=True)
            workers = max(1, self.settings.workers)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                results = pool.map(self._write_document_note, document_tasks)
                for index, error in enumerate(results, 1):
                    if error is None:
                        report.documents_written += 1
                    else:
                        report.failures.append(error)
                    if index % PROGRESS_EVERY == 0 or index == total:
                        print(
                            f"  processed {index}/{total}",
                            file=sys.stderr,
                            flush=True,
                        )

        # Phase 2: one summary per group, from the notes on disk.
        group_tasks: list[tuple[EntityGroup, dict[str, str], Path]] = []
        for group in groups:
            path = group_summary_path(self.settings, group.entity_id)
            if not force and has_summary(path):
                report.groups_skipped += 1
                continue
            notes = self._load_notes(group)
            missing = [
                article_id
                for article_id in group.article_ids
                if article_id not in notes
            ]
            if missing:
                report.failures.append(
                    f"{group.entity_id}: no note for {', '.join(missing)}"
                )
                continue
            group_tasks.append((group, notes, path))

        total = len(group_tasks)
        if total:
            print(
                f"  group summaries: {total} to write",
                file=sys.stderr,
                flush=True,
            )
            workers = max(1, self.settings.workers)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                results = pool.map(self._write_group_summary, group_tasks)
                for index, (task, error) in enumerate(
                    zip(group_tasks, results), 1
                ):
                    group = task[0]
                    if error is None:
                        report.groups_written += 1
                        print(
                            f"  group {index}/{total}: {group.entity_id} "
                            f"({group.size} docs)",
                            file=sys.stderr,
                            flush=True,
                        )
                    else:
                        report.failures.append(error)

        report.elapsed = time.monotonic() - started
        return report

    # -- internals ---------------------------------------------------------
    def _load_notes(self, group: EntityGroup) -> dict[str, str]:
        """Read the notes that exist for ``group`` from disk."""
        notes: dict[str, str] = {}
        for article_id in group.article_ids:
            path = individual_summary_path(
                self.settings, group.entity_id, article_id
            )
            if has_summary(path):
                notes[article_id] = read_text(path).strip()
        return notes

    def _write_document_note(
        self, task: tuple[EntityGroup, str, Path]
    ) -> str | None:
        """Write one note; return an error message or ``None``."""
        group, article_id, path = task
        article = self.articles.get(article_id)
        if article is None:
            return f"{group.entity_id}/{article_id}: not in the article corpus"
        try:
            summary = self.summarise_document(group, article)
        except Exception as exc:  # noqa: BLE001 - one bad call must not stop the run
            return f"{group.entity_id}/{article_id}: {exc}"
        try:
            write_text(path, summary)
        except OSError as exc:
            return f"{group.entity_id}/{article_id}: cannot write {path}: {exc}"
        return None

    def _write_group_summary(
        self, task: tuple[EntityGroup, dict[str, str], Path]
    ) -> str | None:
        """Write one group summary; return an error message or ``None``."""
        group, notes, path = task
        try:
            summary = self.summarise_group(group, notes)
        except Exception as exc:  # noqa: BLE001 - one bad call must not stop the run
            return f"{group.entity_id}: {exc}"
        try:
            write_text(path, summary)
        except OSError as exc:
            return f"{group.entity_id}: cannot write {path}: {exc}"
        return None


__all__ = [
    "GroupSummarizer",
    "SummaryError",
    "SummaryReport",
    "make_model",
]