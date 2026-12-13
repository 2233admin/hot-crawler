"""The row store: one Parquet file per board.

Rows are merged by document identity, so re-running a job keeps one copy per
document. Each board has its own file and its own lock; writers of different
boards never wait for each other. The lock file is a stable sidecar because
the Parquet inode changes at every publication.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from math import isfinite
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .records import normalize_date
from .schema import HOT_SCHEMA


DEFAULT_STORE = Path(__file__).resolve().parent.parent.parent / "data" / "hot"


def store_path(board: str, store: Path) -> Path:
    """Where one board's rows live."""
    return store / board / "rows.parquet"


@contextmanager
def board_lock(path: Path):
    """Hold the OS lock on a stable sidecar file."""
    with path.open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX)
        yield  # Closing the descriptor releases the OS lock even on failure.


def _merged_row(row: dict, old: dict | None) -> dict:
    """Merge one new row into the row already stored under the same code."""
    if old is None:
        return row
    if row.get("kind") == "market" and row["volume"] is None:
        volume = old.get("volume")
        if (
            volume is not None
            and isfinite(volume)
            and (volume > 0 or (volume == 0 and old.get("kind") == "market"))
        ):
            return {**row, "volume": volume}
    if row.get("kind") == "post":
        preserved = {
            field: old.get(field)
            for field in ("source_at", "likes", "comments", "shares", "plays")
            if row.get(field) is None and old.get(field) is not None
        }
        if preserved:
            return {**row, **preserved}
    return row


def save_rows(rows: list[dict], board: str, store: Path | str) -> Path:
    """Merge and publish under one board's interprocess lock."""
    store = Path(store)
    target = store_path(board, store)
    if not rows:
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    with board_lock(target.with_suffix(".lock")):
        merged: dict[str, dict] = {}
        if target.exists():
            with pq.ParquetFile(target) as old:
                merged.update((row["code"], row) for row in old.read().to_pylist())
        for row in rows:
            legacy_code = row.get("_legacy_code")
            if legacy_code:
                old = merged.get(legacy_code)
                if (
                    old
                    and old.get("board") == board
                    and old.get("uid") == row["uid"]
                    and normalize_date(old.get("created_at") or "")[:10]
                    == row["source_at"][:10]
                    and (
                        "_legacy_text" not in row
                        or old.get("text") == row["_legacy_text"]
                    )
                ):
                    del merged[legacy_code]
            merged[row["code"]] = _merged_row(row, merged.get(row["code"]))
        ordered = [merged[code] for code in sorted(merged)]
        temporary = target.with_suffix(".tmp")
        try:
            pq.write_table(
                pa.Table.from_pylist(ordered, schema=HOT_SCHEMA),
                temporary,
                compression="snappy",
            )
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return target


def load_rows(board: str = "", store: Path | str = DEFAULT_STORE) -> list[dict]:
    """Stored rows, optionally for one board."""
    store = Path(store)
    rows: list[dict] = []
    if store.exists():
        for path in sorted(store.rglob("rows.parquet")):
            rows.extend(pq.ParquetFile(path).read().to_pylist())
    if board:
        rows = [row for row in rows if row["board"] == board]
    return sorted(rows, key=lambda row: row["created_at"])


def board_summary(store: Path | str) -> list[dict]:
    """One row per board: how many documents it holds and when it was last updated."""
    store = Path(store)
    summary: list[dict] = []
    if not store.exists():
        return summary
    for path in sorted(store.rglob("rows.parquet")):
        table = pq.ParquetFile(path).read()
        rows = table.to_pylist()
        board = path.parent.name
        stamps = sorted(row["created_at"] for row in rows if row.get("created_at"))
        summary.append(
            {
                "board": board,
                "documents": len(rows),
                "latest": stamps[-1] if stamps else "",
            }
        )
    return summary
