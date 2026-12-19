"""Entity extraction over the MultiHopRAG article corpus.

One LLM call per article: the model reads the article and returns the entities
that belong to a fixed set of categories (person, organization, location,
product, event). Results are collected into a single JSON file.

Run it as a script or as a module, from the repo root::

    uv run python extraction/main.py --limit 3
    uv run python -m extraction.main

The modules are deliberately flat and independent of the ``openviking_agent``
package: ``settings`` (configuration), ``schemas`` (Pydantic contracts),
``prompts`` (extraction instructions), ``extractor`` (LLM calls), ``validator``
(result checks) and ``main`` (orchestration).
"""

from __future__ import annotations

__all__: list[str] = []
