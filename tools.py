"""Tools for reading OpenViking progressive-context summaries.

OpenViking stores two summary layers per *directory*:

* **L0** (``.abstract.md``): a short, high-level abstract.
* **L1** (``.overview.md``): a longer overview / navigation guide.

These live inside the OpenViking service and are addressed with ``viking://``
URIs, not on the local filesystem. The SDK reads them via
``client.abstract(uri)`` (L0) and ``client.overview(uri)`` (L1).

This module exposes:

* :func:`read_summary` - the plain Python service function.
* :data:`read_directory_summary` - a LangChain tool wrapper for the agent.
* a small CLI (``python tools.py <uri> [L0|L1]``) for quick manual checks.

Connection settings are read from the environment (``OPENVIKING_URL``,
``OPENVIKING_API_KEY``), optionally loaded from a local ``.env`` file, so no
credentials or URLs are hard-coded.
"""

from __future__ import annotations

import os
import sys
from typing import Optional

from openviking_sdk import SyncHTTPClient
from openviking_sdk.errors import OpenVikingError

# Load a local .env if python-dotenv is available; harmless otherwise.
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover - optional dependency
    pass


# Accepted aliases mapped to the canonical layer name.
_LAYER_ALIASES = {
    "l0": "L0",
    "0": "L0",
    "abstract": "L0",
    "l1": "L1",
    "1": "L1",
    "overview": "L1",
}


def _normalize_layer(layer: str) -> str:
    """Map a user-supplied layer name to canonical ``L0``/``L1``."""
    key = str(layer).strip().lower()
    try:
        return _LAYER_ALIASES[key]
    except KeyError:
        raise ValueError(
            f"Unknown layer {layer!r}. Use 'L0' (abstract) or 'L1' (overview)."
        ) from None


def make_client() -> SyncHTTPClient:
    """Build and initialize an OpenViking client from environment config."""
    url = os.getenv("OPENVIKING_URL")
    if not url:
        raise RuntimeError(
            "OPENVIKING_URL is not set. Point it at the running OpenViking "
            "service, e.g. OPENVIKING_URL=http://localhost:1933"
        )
    client = SyncHTTPClient(url=url, api_key=os.getenv("OPENVIKING_API_KEY"))
    client.initialize()
    return client


def read_summary(
    uri: str,
    layer: str = "L0",
    *,
    client: Optional[SyncHTTPClient] = None,
) -> str:
    """Read the L0 (abstract) or L1 (overview) summary for a directory.

    Parameters
    ----------
    uri:
        A ``viking://`` directory URI, e.g. ``viking://resources/multihoprag/``.
    layer:
        ``"L0"``/``"abstract"`` for the short abstract, or
        ``"L1"``/``"overview"`` for the longer overview.
    client:
        Optional pre-built client to reuse. When omitted a client is created
        and closed for this call.

    Returns
    -------
    str
        The summary text. An empty string means the layer exists but is empty.

    Raises
    ------
    ValueError
        If ``layer`` is not recognised or ``uri`` is not a ``viking://`` URI.
    RuntimeError
        If no OpenViking connection is configured.
    OpenVikingError
        Propagated from the SDK for backend/permission/not-found failures.
    """
    canonical = _normalize_layer(layer)
    if not uri.startswith("viking://"):
        raise ValueError(f"Expected a viking:// URI, got {uri!r}.")

    owns_client = client is None
    if owns_client:
        client = make_client()
    try:
        if canonical == "L0":
            return client.abstract(uri=uri)
        return client.overview(uri=uri)
    finally:
        if owns_client:
            client.close()


# ---------------------------------------------------------------------------
# LangChain tool wrapper for the agent
# ---------------------------------------------------------------------------
try:
    from typing import Annotated

    from langchain_core.tools import tool
    from pydantic import Field

    @tool
    def read_directory_summary(
        uri: Annotated[
            str,
            Field(
                description=(
                    "A viking:// directory URI, "
                    "e.g. viking://resources/multihoprag/"
                )
            ),
        ],
        layer: Annotated[
            str,
            Field(
                description=(
                    "Which summary layer to read: 'L0' (short abstract) "
                    "or 'L1' (longer overview)."
                )
            ),
        ] = "L0",
    ) -> str:
        """Read a directory's OpenViking summary (L0 abstract or L1 overview).

        Use this to understand what a folder contains before browsing into it.
        L0 is a short abstract; L1 is a longer overview / navigation guide.
        Returns the summary text, or a message explaining why it is unavailable.
        """
        try:
            text = read_summary(uri, layer)
        except ValueError as exc:
            return f"Invalid request: {exc}"
        except OpenVikingError as exc:
            return f"OpenViking error reading {layer} summary for {uri}: {exc}"
        except Exception as exc:  # noqa: BLE001 - surface a clear message to the model
            return f"Failed to read {layer} summary for {uri}: {exc}"

        if not text:
            return f"No {_normalize_layer(layer)} summary is available for {uri}."
        return text

    __all__ = ["read_summary", "make_client", "read_directory_summary"]
except ImportError:  # pragma: no cover - langchain optional at import time
    read_directory_summary = None  # type: ignore[assignment]
    __all__ = ["read_summary", "make_client"]


# ---------------------------------------------------------------------------
# CLI: python tools.py <uri> [L0|L1]
# ---------------------------------------------------------------------------
def _main(argv: list[str]) -> int:
    if not 1 <= len(argv) <= 2:
        print("Usage: python tools.py <viking://uri> [L0|L1]", file=sys.stderr)
        return 2
    uri = argv[0]
    layer = argv[1] if len(argv) == 2 else "L0"
    try:
        text = read_summary(uri, layer)
    except (ValueError, RuntimeError, OpenVikingError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(text if text else f"<no {_normalize_layer(layer)} summary for {uri}>")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main(sys.argv[1:]))

