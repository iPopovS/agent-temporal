"""Plain-text run traces for the agent CLI.

One file per run under ``traces/`` (override with ``--trace-dir``). The trace
records the request, every tool call with its arguments, every tool result and
the final answer. The CLI echoes it to stderr so stdout stays clean for the
answer.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Self, TextIO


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


__all__ = ["Trace", "open_trace"]
