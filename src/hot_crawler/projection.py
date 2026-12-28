"""Read-only board metadata projection surface.

Each published board can project a compact `meta.json` descriptor alongside
`rows.parquet`. Readers inspect projected descriptors strictly read-only
without parsing every Parquet file or mutating the store directory.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from .jobs import Job
from .store import _read_parquet_rows

META_FILENAME = "meta.json"
SCHEMA_VERSION = "hot-board/1"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _file_sha256(path: Path) -> str | None:
    if not path.is_file():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def project_board_meta(
    board_dir: Path,
    *,
    job: Job | None = None,
    rows: list[dict] | None = None,
    updated_at: str | None = None,
) -> dict:
    """Compute a read-only projection descriptor for one board directory."""
    board_dir = Path(board_dir)
    parquet_path = board_dir / "rows.parquet"
    if rows is None:
        active_rows = _read_parquet_rows(parquet_path) if parquet_path.is_file() else []
    else:
        active_rows = list(rows)

    resolved_updated_at = updated_at if updated_at is not None else _utc_now_iso()
    board = job.board if job is not None else board_dir.name
    job_id = job.id if job is not None else None
    market = job.market if job is not None else "unscoped"
    kind = (
        job.kind
        if job is not None
        else (next((r.get("kind") for r in active_rows if r.get("kind")), None) or "")
    )
    tz = job.timezone if job is not None else ""

    latest_created_at = max(
        (str(row["created_at"]) for row in active_rows if row.get("created_at")),
        default="",
    )
    captured_stamps = [
        str(row["captured_at"]) for row in active_rows if row.get("captured_at")
    ]
    if captured_stamps:
        latest_captured_at = max(captured_stamps)
    elif job is not None and job.date == "now" and latest_created_at:
        latest_captured_at = latest_created_at
    elif updated_at is not None:
        latest_captured_at = updated_at
    elif parquet_path.is_file():
        latest_captured_at = datetime.fromtimestamp(
            parquet_path.stat().st_mtime, tz=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        latest_captured_at = resolved_updated_at if active_rows else ""

    inferred_rows = sum(
        1 for row in active_rows if row.get("timestamp_inferred") is True
    )
    return {
        "schema_version": SCHEMA_VERSION,
        "board": board,
        "job_id": job_id,
        "market": market,
        "kind": kind,
        "timezone": tz,
        "row_count": len(active_rows),
        "inferred_timestamp_rows": inferred_rows,
        "latest_created_at": latest_created_at,
        "latest_captured_at": latest_captured_at,
        "rows_parquet_sha256": _file_sha256(parquet_path),
        "updated_at": resolved_updated_at,
    }


def write_board_meta(
    board_dir: Path,
    *,
    job: Job | None = None,
    rows: list[dict] | None = None,
    updated_at: str | None = None,
) -> Path:
    """Atomically publish `meta.json` for one board via `.tmp` + `os.replace`."""
    board_dir = Path(board_dir)
    meta = project_board_meta(board_dir, job=job, rows=rows, updated_at=updated_at)
    board_dir.mkdir(parents=True, exist_ok=True)
    target = board_dir / META_FILENAME
    temporary = target.with_suffix(".tmp")
    try:
        temporary.write_text(
            json.dumps(meta, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return target


def list_projected_boards(root: Path) -> list[dict]:
    """Read every projected `meta.json` under `root` strictly read-only."""
    root = Path(root)
    if not root.exists():
        return []
    projected: list[tuple[str, str, dict]] = []
    for path in sorted(root.rglob(META_FILENAME)):
        if not path.is_file():
            continue
        payload = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            projected.append((str(payload.get("board") or ""), str(path), payload))
    projected.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in projected]
