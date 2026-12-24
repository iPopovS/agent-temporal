# The folder is deliberately named ``Scripts`` (it mirrors the repository
# layout), which pep8-naming would flag as an invalid module name.
# ruff: noqa: N999

"""Standalone analysis scripts over the MultiHopRAG artefacts.

Each script is a flat, self-contained module with an ``argparse`` CLI, so it can
be run either as a file or as a module from the repo root::

    uv run python Scripts/entity_group_stats.py
    uv run python -m Scripts.entity_group_stats

``entity_group_stats`` groups the documents of ``data/entities.json`` by the
entities they share and reports the group statistics.

``download_multihoprag`` downloads the MultiHopRAG dataset from Hugging Face and
rebuilds ``data/`` (articles, queries and the Markdown mirror).
"""

from __future__ import annotations

__all__: list[str] = []
