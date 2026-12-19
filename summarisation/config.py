"""Configuration for the entity-group summarisation pipeline.

The LLM connection comes from the repo-root ``.env`` (``LLM_URL``,
``LLM_API_KEY``, ``MODEL``), the same variables the agent and the extraction
pipeline use. Everything else has a sensible default and can be overridden on
the command line.

The LLM fields default to an empty string so that ``--index-only`` and
``--dry-run`` work without a key; ``require_llm`` raises the readable error
only when a model is actually about to be called.
"""

from __future__ import annotations

from pathlib import Path

from dotenv import load_dotenv
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# The repo-root .env holds LLM_URL / LLM_API_KEY / MODEL (see README).
load_dotenv()

# summarisation/config.py -> summarisation/ -> repo root.
REPO_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    """Runtime configuration, read from the environment (case-insensitive)."""

    model_config = SettingsConfigDict(extra="ignore", case_sensitive=False)

    # --- LLM connection (required only when the model is called) ---
    llm_url: str = Field(default="", description="OpenAI-compatible base URL (LLM_URL).")
    llm_api_key: str = Field(default="", description="API key (LLM_API_KEY).")
    model: str = Field(default="", description="Model name (MODEL).")

    # --- generation ---
    temperature: float = 0.0
    max_retries: int = 3
    request_timeout: float = 120.0

    # --- pipeline ---
    workers: int = 4
    entities_path: Path = REPO_ROOT / "data" / "entities.json"
    articles_path: Path = REPO_ROOT / "data" / "articles.jsonl"
    output_root: Path = REPO_ROOT / "data" / "summarisations"
    index_path: Path = REPO_ROOT / "data" / "entity_index.json"
    # Groups smaller than this are not groups: they are left out of the index.
    min_group_articles: int = 2
    # 0 sends the whole article; the longest one in the corpus is ~71k chars.
    max_document_chars: int = 40_000
    max_document_note_words: int = 180
    max_group_summary_words: int = 600

    @property
    def individual_root(self) -> Path:
        """Folder holding the per-document notes."""
        return self.output_root / "individual"

    @property
    def group_root(self) -> Path:
        """Folder holding the per-group summaries."""
        return self.output_root / "group"

    def require_llm(self) -> None:
        """Raise a readable error when the LLM connection is not configured."""
        missing = [
            name
            for name in ("llm_url", "llm_api_key", "model")
            if not getattr(self, name)
        ]
        if missing:
            raise RuntimeError(
                "Missing environment variable(s): "
                + ", ".join(name.upper() for name in missing)
                + ". Set them in the repo-root .env file."
            )


def get_settings() -> Settings:
    """Build settings from the environment and the defaults above."""
    return Settings()


__all__ = ["REPO_ROOT", "Settings", "get_settings"]
