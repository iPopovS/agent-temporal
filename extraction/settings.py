"""Configuration for the entity-extraction pipeline.

The LLM connection comes from the repo-root ``.env`` (``LLM_URL``,
``LLM_API_KEY``, ``MODEL``), the same variables the agent uses. Everything else
has a sensible default and can be overridden on the command line.
"""

from __future__ import annotations

from pathlib import Path

from dotenv import load_dotenv
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

# The repo-root .env holds LLM_URL / LLM_API_KEY / MODEL (see README).
load_dotenv()

# extraction/settings.py -> extraction/ -> repo root.
REPO_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    """Runtime configuration, read from the environment (case-insensitive)."""

    model_config = SettingsConfigDict(extra="ignore", case_sensitive=False)

    # --- LLM connection (required) ---
    llm_url: str = Field(description="OpenAI-compatible base URL (LLM_URL).")
    llm_api_key: str = Field(description="API key (LLM_API_KEY).")
    model: str = Field(description="Model name (MODEL).")

    # --- generation ---
    temperature: float = 0.0
    max_retries: int = 3
    request_timeout: float = 120.0

    # --- pipeline ---
    workers: int = 4
    articles_path: Path = REPO_ROOT / "data" / "articles.jsonl"
    output_path: Path = REPO_ROOT / "data" / "entities.json"
    # 0 sends the whole article; the longest one in the corpus is ~71k chars.
    max_article_chars: int = 0
    max_entities_per_doc: int = 100


def get_settings() -> Settings:
    """Build settings from the environment, with a readable error if incomplete."""
    try:
        return Settings()
    except ValidationError as exc:
        missing = sorted(
            {
                str(error["loc"][0])
                for error in exc.errors()
                if error["type"] == "missing"
            }
        )
        if missing:
            raise RuntimeError(
                "Missing environment variable(s): "
                + ", ".join(name.upper() for name in missing)
                + ". Set them in the repo-root .env file."
            ) from exc
        raise


__all__ = ["REPO_ROOT", "Settings", "get_settings"]
