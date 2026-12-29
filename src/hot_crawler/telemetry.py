"""Structured JSONL observability sinks for crawler execution."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any, Protocol, runtime_checkable


def _utc_timestamp() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


@runtime_checkable
class TelemetrySink(Protocol):
    """Minimal protocol for structured event sinks."""

    def emit(self, event: str, **fields: Any) -> dict[str, Any]:
        """Record one structured telemetry event."""
        ...


class JsonlTelemetrySink:
    """Append-only thread-safe JSONL event sink writing to a path or IO stream."""

    def __init__(self, target: Path | str | IO[str]) -> None:
        self._lock = threading.Lock()
        if isinstance(target, (Path, str)):
            self._path: Path | None = Path(target)
            self._stream: IO[str] | None = None
        else:
            self._path = None
            self._stream = target

    def emit(self, event: str, **fields: Any) -> dict[str, Any]:
        record: dict[str, Any] = {"ts": _utc_timestamp(), "event": event, **fields}
        line = json.dumps(record, ensure_ascii=False, default=str) + "\n"
        with self._lock:
            if self._path is not None:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                with self._path.open("a", encoding="utf-8") as handle:
                    handle.write(line)
                    handle.flush()
            elif self._stream is not None:
                self._stream.write(line)
                self._stream.flush()
        return record


class MemoryTelemetrySink:
    """In-memory thread-safe telemetry sink for tests and benchmarks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.events: list[dict[str, Any]] = []

    def emit(self, event: str, **fields: Any) -> dict[str, Any]:
        record: dict[str, Any] = {"ts": _utc_timestamp(), "event": event, **fields}
        with self._lock:
            self.events.append(record)
        return record

    def events_of(self, event: str) -> list[dict[str, Any]]:
        with self._lock:
            return [item for item in self.events if item.get("event") == event]
