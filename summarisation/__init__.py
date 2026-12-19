"""Entity-centred summarisation over the MultiHopRAG article corpus.

An *entity group* is the set of documents that mention the same entity (keyed
on ``name + category``, case-insensitive). For every selected group the
pipeline writes one note per document, relative to the entity that defines the
group, and then one summary of the whole group built from those notes::

    data/summarisations/individual/{entity_id}/{article_id}/summarisation.txt
    data/summarisations/group/{entity_id}/summarisation.txt
    data/entity_index.json

Run it as a script or as a module, from the repo root::

    uv run python summarisation/main.py --group-size 17
    uv run python summarisation/main.py --group-size 17 --dry-run
    uv run python summarisation/main.py --entity-id org-google --force
    uv run python -m summarisation.main --index-only

The modules are deliberately flat and independent of the ``openviking_agent``
package: ``config`` (paths, model settings, limits), ``utils`` (loading, ids,
I/O), ``build_entity_groups`` (grouping and the entity index), ``prompts``
(document note and group summary instructions), ``summarize_groups`` (LLM
calls) and ``main`` (orchestration).
"""

from __future__ import annotations

__all__: list[str] = []
