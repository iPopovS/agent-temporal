"""Plain-text run traces for the agent CLI.

One file per run under ``traces/`` (override with ``--trace-dir``). The trace
records the request, every tool call with its arguments, every tool result and
the final answer. The CLI echoes it to stderr so stdout stays clean for the
answer.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any, Self, TextIO

_SAFE_COMPONENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_component(value: str) -> str:
    cleaned = _SAFE_COMPONENT_RE.sub("_", value).strip("._") or "unnamed"
    return cleaned


class Trace:
    """Append-only text trace backed by a single file."""

    def __init__(self, path: Path, stream: TextIO | None = None) -> None:
        self.path = path
        self.stream = stream
        path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = path.open("w", encoding="utf-8")

    def write(self, text: str = "", *, echo: bool = True) -> None:
        """Append one line to the file and echo it to ``stream``, if any."""
        self._handle.write(f"{text}\n")
        self._handle.flush()
        if echo and self.stream is not None:
            print(text, file=self.stream, flush=True)

    def section(self, title: str, body: str, *, echo: bool = True) -> None:
        """Append a titled block, indenting every line of ``body``."""
        self.write(f"\n[{title}]", echo=echo)
        for line in body.splitlines() or [""]:
            self.write(f"  {line}", echo=echo)

    def close(self) -> None:
        self._handle.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


def open_trace(directory: Path | str, *, stream: TextIO | None = None) -> Trace:
    """Create a trace file named after the current time."""
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    return Trace(Path(directory) / f"trace-{stamp}.txt", stream=stream)


class StructuredTrace:
    """Append-only JSONL trace backed by a single file."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self.path.open("a", encoding="utf-8")

    def write_line(self, line: str) -> None:
        """Append one already-serialized JSON line."""
        self._handle.write(f"{line}\n")
        self._handle.flush()

    def write(self, record: Mapping[str, Any]) -> None:
        """Append one structured record as a JSON line."""
        self.write_line(json.dumps(record, ensure_ascii=False, default=str))

    def close(self) -> None:
        self._handle.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


def structured_trace_path(directory: Path | str, job_id: str) -> Path:
    """Return the per-job JSONL trace path under ``<directory>/temporal``."""
    return Path(directory) / "temporal" / f"{_safe_component(job_id)}.jsonl"


def open_structured_trace(directory: Path | str, job_id: str) -> StructuredTrace:
    """Open the per-job JSONL trace for ``job_id``."""
    return StructuredTrace(structured_trace_path(directory, job_id))


__all__ = [
    "StructuredTrace",
    "Trace",
    "open_structured_trace",
    "open_trace",
    "structured_trace_path",
]
