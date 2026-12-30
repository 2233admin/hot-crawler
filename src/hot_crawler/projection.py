"""Read-only board projection tree, atomic transitions, and offline read view.

Each published board materializes a self-contained read-only projection tree:
- ``meta.json``: board descriptor (schema ``hot-board/2``, backward-compatible
  with ``hot-board/1`` readers)
- ``latest.jsonl``: deterministic compact JSONL rows sorted by
  ``observed_at`` desc, ``rank`` asc, ``id`` asc (inspectable with grep/jq/head
  without PyArrow)
- ``by_date/index.json``: per-day counts split into verified vs inferred
  timestamps plus unparsed row counts

Writes go through ``ProjectionTransition`` guarded by an ``EpochFence`` so
failed or stale transitions leave previously committed projections untouched.
Reads go through ``OfflineReadView`` strictly read-only without creating
directories or repairing corrupt artifacts.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from .body_store import BODIES_DIRNAME, BodyStore, OfflineMissError
from .jobs import Job
from .schema import HOT_SCHEMA
from .store import _read_parquet_rows

META_FILENAME = "meta.json"
LATEST_FILENAME = "latest.jsonl"
BY_DATE_DIR = "by_date"
BY_DATE_INDEX = "index.json"

PROJECTION_SCHEMA_VERSION = "hot-board/2"
SCHEMA_VERSION = PROJECTION_SCHEMA_VERSION
COMPAT_SCHEMA_VERSION = "hot-board/1"
BY_DATE_SCHEMA_VERSION = "hot-board-dates/1"

GITIGNORE_FILENAME = ".gitignore"
READONLY_NOTICE_FILENAME = "PROJECTION_READONLY.txt"
_GITIGNORE_CONTENT = "# Managed by hot-crawler read-only projection\n*.tmp\n"
_READONLY_NOTICE_CONTENT = (
    "Managed by hot-crawler.\n"
    "Projection files (meta.json, latest.jsonl, by_date/index.json) are read-only\n"
    "materialized views; do not edit them in place.\n"
)

_PROJECTED_FILES: list[str] = [
    META_FILENAME,
    LATEST_FILENAME,
    f"{BY_DATE_DIR}/{BY_DATE_INDEX}",
]
_REQUIRED_META_KEYS: frozenset[str] = frozenset(
    {"schema_version", "board", "row_count", "updated_at"}
)
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class StaleTransitionError(RuntimeError):
    """Raised when a projection transition targets an outdated invalidation epoch."""


class ProjectionCorruptError(ValueError):
    """Raised when a projected file on disk is malformed or missing required fields."""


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


def _parquet_columns(path: Path, rows: list[dict]) -> list[str]:
    if path.is_file():
        try:
            return list(pq.ParquetFile(path).schema_arrow.names)
        except OSError:
            pass
    if rows:
        keys: list[str] = []
        seen: set[str] = set()
        for name in HOT_SCHEMA.names:
            if any(name in row for row in rows):
                keys.append(name)
                seen.add(name)
        for row in rows:
            for key in row:
                if key not in seen:
                    keys.append(key)
                    seen.add(key)
        return keys
    return list(HOT_SCHEMA.names)


def _board_name_from_dir(board_dir: Path) -> str:
    name = board_dir.name
    if name.startswith("board=") and len(name) > 6:
        return name[6:]
    return name


def _is_valid_iso_date(day: str) -> bool:
    if not _ISO_DATE_RE.fullmatch(day):
        return False
    try:
        datetime.strptime(day, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _row_observed_key(row: dict) -> str:
    for key in ("observed_at", "captured_at", "created_at"):
        val = row.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


def _row_rank_key(row: dict) -> tuple[int, float]:
    val = row.get("rank")
    if val is None or isinstance(val, bool):
        return (1, 0.0)
    try:
        return (0, float(val))
    except (TypeError, ValueError):
        return (1, 0.0)


def _row_id_key(row: dict) -> str:
    for key in ("id", "code"):
        val = row.get(key)
        if val is not None and str(val) != "":
            return str(val)
    return ""


def sort_rows_for_latest(rows: list[dict]) -> list[dict]:
    """Deterministically sort rows by observed_at desc, rank asc, id asc."""
    ordered = sorted(rows, key=lambda r: (_row_rank_key(r), _row_id_key(r)))
    ordered.sort(key=_row_observed_key, reverse=True)
    return ordered


def render_latest_jsonl(rows: list[dict]) -> str:
    """Serialize rows into deterministic compact UTF-8 JSONL."""
    ordered = sort_rows_for_latest(rows)
    if not ordered:
        return ""
    lines = [
        json.dumps(
            row,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        for row in ordered
    ]
    return "\n".join(lines) + "\n"


def build_by_date_index(
    board: str,
    rows: list[dict],
    *,
    invalidation_epoch: int = 0,
) -> dict[str, Any]:
    """Aggregate per-day verified vs inferred row counts from `created_at[:10]`."""
    dates: dict[str, dict[str, int]] = {}
    unparsed_count = 0
    for row in rows:
        created = str(row.get("created_at") or "").strip()
        day = created[:10] if len(created) >= 10 else ""
        if not _is_valid_iso_date(day):
            unparsed_count += 1
            continue
        bucket = dates.setdefault(day, {"total": 0, "verified": 0, "inferred": 0})
        bucket["total"] += 1
        if row.get("timestamp_inferred") is True:
            bucket["inferred"] += 1
        else:
            bucket["verified"] += 1
    return {
        "schema_version": BY_DATE_SCHEMA_VERSION,
        "board": board,
        "invalidation_epoch": invalidation_epoch,
        "dates": dict(sorted(dates.items())),
        "unparsed_count": unparsed_count,
    }


class EpochFence:
    """Thread-safe per-board monotonic integer invalidation epoch tracker."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._commit_lock = threading.RLock()
        self._epochs: dict[str, int] = {}

    def current(self, board: str) -> int:
        with self._lock:
            return self._epochs.get(board, 0)

    def sync(self, board: str, epoch: int) -> int:
        """Advance local floor to at least `epoch` without decrementing."""
        with self._lock:
            cur = self._epochs.get(board, 0)
            if epoch > cur:
                self._epochs[board] = epoch
            return self._epochs.get(board, 0)

    def advance(self, board: str, expected_epoch: int) -> int:
        """Atomically increment the epoch for `board` iff it matches `expected_epoch`."""
        with self._lock:
            cur = self._epochs.get(board, 0)
            if cur != expected_epoch:
                raise StaleTransitionError(
                    f"board {board!r} epoch drifted: expected {expected_epoch}, current {cur}"
                )
            nxt = cur + 1
            self._epochs[board] = nxt
            return nxt


def _read_disk_epoch(meta_path: Path) -> int:
    if not meta_path.is_file():
        return 0
    try:
        payload = json.loads(meta_path.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            epoch = payload.get("invalidation_epoch", 0)
            if isinstance(epoch, int) and not isinstance(epoch, bool) and epoch >= 0:
                return epoch
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return 0
    return 0


def _ensure_root_markers(store_root: Path) -> None:
    """Write host-owned read-only root markers if absent."""
    store_root.mkdir(parents=True, exist_ok=True)
    gitignore = store_root / GITIGNORE_FILENAME
    if not gitignore.exists():
        gitignore.write_text(_GITIGNORE_CONTENT, encoding="utf-8")
    notice = store_root / READONLY_NOTICE_FILENAME
    if not notice.exists():
        notice.write_text(_READONLY_NOTICE_CONTENT, encoding="utf-8")


def project_board_meta(
    board_dir: Path,
    *,
    job: Job | None = None,
    rows: list[dict] | None = None,
    updated_at: str | None = None,
    body_sha256: str | None = None,
    listing_mode: str | None = None,
    freshness_ttl_s: int | None = None,
    invalidation_epoch: int = 0,
    parquet_path: Path | None = None,
) -> dict[str, Any]:
    """Compute a read-only projection descriptor for one board directory."""
    board_dir = Path(board_dir)
    resolved_parquet = (
        Path(parquet_path) if parquet_path is not None else board_dir / "rows.parquet"
    )
    if rows is None:
        active_rows = (
            _read_parquet_rows(resolved_parquet) if resolved_parquet.is_file() else []
        )
    else:
        active_rows = list(rows)

    resolved_updated_at = updated_at if updated_at is not None else _utc_now_iso()
    board = job.board if job is not None else _board_name_from_dir(board_dir)
    job_id = job.id if job is not None else None
    market = job.market if job is not None else "unscoped"
    kind = (
        job.kind
        if job is not None
        else (next((r.get("kind") for r in active_rows if r.get("kind")), None) or "")
    )
    tz = job.timezone if job is not None else ""
    resolved_listing_mode = (
        listing_mode
        if listing_mode is not None
        else (job.needs.listing_mode if job is not None else "partial")
    )

    created_stamps = [
        str(row["created_at"]) for row in active_rows if row.get("created_at")
    ]
    created_at_min = min(created_stamps) if created_stamps else ""
    created_at_max = max(created_stamps) if created_stamps else ""
    latest_created_at = created_at_max

    observed_stamps = [
        str(row.get("observed_at") or row.get("captured_at"))
        for row in active_rows
        if row.get("observed_at") or row.get("captured_at")
    ]
    if observed_stamps:
        observed_at_min = min(observed_stamps)
        observed_at_max = max(observed_stamps)
        latest_captured_at = observed_at_max
    elif job is not None and job.date == "now" and latest_created_at:
        latest_captured_at = latest_created_at
        observed_at_min = created_at_min
        observed_at_max = latest_created_at
    elif updated_at is not None:
        latest_captured_at = updated_at
        observed_at_min = updated_at if active_rows else ""
        observed_at_max = updated_at if active_rows else ""
    elif resolved_parquet.is_file():
        mtime_iso = datetime.fromtimestamp(
            resolved_parquet.stat().st_mtime, tz=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        latest_captured_at = mtime_iso
        observed_at_min = mtime_iso if active_rows else ""
        observed_at_max = mtime_iso if active_rows else ""
    else:
        latest_captured_at = resolved_updated_at if active_rows else ""
        observed_at_min = latest_captured_at
        observed_at_max = latest_captured_at

    row_count = len(active_rows)
    inferred_rows = sum(
        1 for row in active_rows if row.get("timestamp_inferred") is True
    )
    inferred_ratio = round(inferred_rows / row_count, 6) if row_count > 0 else 0.0
    parquet_sha = _file_sha256(resolved_parquet)
    parquet_bytes = resolved_parquet.stat().st_size if resolved_parquet.is_file() else 0

    return {
        "schema_version": PROJECTION_SCHEMA_VERSION,
        "compat_version": COMPAT_SCHEMA_VERSION,
        "board": board,
        "job_id": job_id,
        "market": market,
        "kind": kind,
        "timezone": tz,
        "row_count": row_count,
        "inferred_timestamp_rows": inferred_rows,
        "timestamp_inferred_count": inferred_rows,
        "timestamp_inferred_ratio": inferred_ratio,
        "latest_created_at": latest_created_at,
        "latest_captured_at": latest_captured_at,
        "created_at_min": created_at_min,
        "created_at_max": created_at_max,
        "observed_at_min": observed_at_min,
        "observed_at_max": observed_at_max,
        "rows_parquet_sha256": parquet_sha,
        "parquet_file": resolved_parquet.name,
        "parquet_sha256": parquet_sha,
        "parquet_bytes": parquet_bytes,
        "columns": _parquet_columns(resolved_parquet, active_rows),
        "body_sha256": body_sha256,
        "listing_mode": resolved_listing_mode,
        "freshness_ttl_s": freshness_ttl_s,
        "invalidation_epoch": invalidation_epoch,
        "projected_files": list(_PROJECTED_FILES),
        "updated_at": resolved_updated_at,
    }


class ProjectionTransition:
    """Atomic commit boundary for one board's full read-only projection tree.

    Stages ``latest.jsonl``, ``by_date/index.json``, and ``meta.json`` to
    temporary files, verifies the invalidation epoch, swaps atomically via
    ``os.replace``, and advances the epoch only on full success. Any error
    cleans up temporary files and restores prior committed artifacts so errors
    carry no persistent effects.
    """

    def __init__(
        self,
        board: str,
        store: Path | str,
        parquet_path: Path | str | None = None,
        rows: list[dict] | None = None,
        expected_epoch: int | None = None,
        fence: EpochFence | None = None,
        *,
        job: Job | None = None,
        body_sha256: str | None = None,
        listing_mode: str | None = None,
        freshness_ttl_s: int | None = None,
        updated_at: str | None = None,
        board_dir: Path | str | None = None,
    ) -> None:
        self.board = board
        self.store = Path(store)
        self.parquet_path = Path(parquet_path) if parquet_path is not None else None
        self.rows = list(rows) if rows is not None else None
        self.expected_epoch = expected_epoch
        self.fence = fence
        self.job = job
        self.body_sha256 = body_sha256
        self.listing_mode = listing_mode
        self.freshness_ttl_s = freshness_ttl_s
        self.updated_at = updated_at
        if board_dir is not None:
            self.board_dir = Path(board_dir)
        elif (
            self.parquet_path is not None
            and self.parquet_path.parent.parent == self.store
        ):
            self.board_dir = self.parquet_path.parent
        elif (self.store / f"board={board}").is_dir() and not (
            self.store / board
        ).is_dir():
            self.board_dir = self.store / f"board={board}"
        else:
            self.board_dir = self.store / board

    def _resolve_rows(self) -> list[dict]:
        if self.rows is not None:
            return self.rows
        pq_path = self.parquet_path or (self.board_dir / "rows.parquet")
        if pq_path.is_file():
            return _read_parquet_rows(pq_path)
        return []

    def _check_epoch_and_next(self) -> tuple[int, int]:
        meta_path = self.board_dir / META_FILENAME
        if self.fence is not None:
            current = self.fence.current(self.board)
            expected = current if self.expected_epoch is None else self.expected_epoch
            if current != expected:
                raise StaleTransitionError(
                    f"board {self.board!r} epoch drifted: expected {expected}, current {current}"
                )
            return expected, expected + 1
        disk_epoch = _read_disk_epoch(meta_path)
        expected = disk_epoch if self.expected_epoch is None else self.expected_epoch
        if disk_epoch != expected:
            raise StaleTransitionError(
                f"board {self.board!r} epoch drifted: expected {expected}, current {disk_epoch}"
            )
        return expected, expected + 1

    def commit(self) -> dict[str, Any]:
        """Stage and atomically publish the full board projection tree."""
        lock_ctx = self.fence._commit_lock if self.fence is not None else threading.RLock()
        with lock_ctx:
            expected_epoch, next_epoch = self._check_epoch_and_next()
            active_rows = self._resolve_rows()
            resolved_parquet = self.parquet_path or (self.board_dir / "rows.parquet")
            meta = project_board_meta(
                self.board_dir,
                job=self.job,
                rows=active_rows,
                updated_at=self.updated_at,
                body_sha256=self.body_sha256,
                listing_mode=self.listing_mode,
                freshness_ttl_s=self.freshness_ttl_s,
                invalidation_epoch=next_epoch,
                parquet_path=resolved_parquet,
            )
            meta["board"] = self.board
            latest_text = render_latest_jsonl(active_rows)
            by_date_payload = build_by_date_index(
                self.board,
                active_rows,
                invalidation_epoch=next_epoch,
            )
            by_date_text = (
                json.dumps(by_date_payload, ensure_ascii=False, indent=2) + "\n"
            )
            meta_text = json.dumps(meta, ensure_ascii=False, indent=2) + "\n"

            board_dir_existed = self.board_dir.exists()
            by_date_dir = self.board_dir / BY_DATE_DIR
            by_date_dir_existed = by_date_dir.exists()
            latest_target = self.board_dir / LATEST_FILENAME
            by_date_target = by_date_dir / BY_DATE_INDEX
            meta_target = self.board_dir / META_FILENAME

            targets = [latest_target, by_date_target, meta_target]
            backups: dict[Path, bytes | None] = {
                path: (path.read_bytes() if path.is_file() else None)
                for path in targets
            }

            nonce = f"{os.getpid()}.{uuid.uuid4().hex}"
            staged: list[tuple[Path, Path]] = []
            swapped: list[Path] = []
            try:
                self.board_dir.mkdir(parents=True, exist_ok=True)
                by_date_dir.mkdir(parents=True, exist_ok=True)

                latest_tmp = self.board_dir / f".{LATEST_FILENAME}.{nonce}.tmp"
                by_date_tmp = by_date_dir / f".{BY_DATE_INDEX}.{nonce}.tmp"
                meta_tmp = self.board_dir / f".{META_FILENAME}.{nonce}.tmp"
                staged = [
                    (latest_tmp, latest_target),
                    (by_date_tmp, by_date_target),
                    (meta_tmp, meta_target),
                ]
                latest_tmp.write_text(latest_text, encoding="utf-8")
                by_date_tmp.write_text(by_date_text, encoding="utf-8")
                meta_tmp.write_text(meta_text, encoding="utf-8")

                # Re-verify epoch immediately before swapping any committed file.
                if self.fence is not None and self.fence.current(self.board) != expected_epoch:
                    raise StaleTransitionError(
                        f"board {self.board!r} epoch drifted before commit: "
                        f"expected {expected_epoch}, current {self.fence.current(self.board)}"
                    )

                for tmp_path, target_path in staged:
                    os.replace(tmp_path, target_path)
                    swapped.append(target_path)

                if self.fence is not None:
                    self.fence.advance(self.board, expected_epoch)
            except BaseException:
                # Roll back any files swapped before the error occurred.
                for target_path in reversed(swapped):
                    prior = backups[target_path]
                    if prior is None:
                        target_path.unlink(missing_ok=True)
                    else:
                        target_path.write_bytes(prior)
                for tmp_path, _ in staged:
                    tmp_path.unlink(missing_ok=True)
                if not by_date_dir_existed and by_date_dir.is_dir():
                    try:
                        by_date_dir.rmdir()
                    except OSError:
                        pass
                if not board_dir_existed and self.board_dir.is_dir():
                    try:
                        self.board_dir.rmdir()
                    except OSError:
                        pass
                raise
            finally:
                for tmp_path, _ in staged:
                    tmp_path.unlink(missing_ok=True)

            _ensure_root_markers(self.store)
            return meta


def write_board_meta(
    board_dir: Path,
    *,
    job: Job | None = None,
    rows: list[dict] | None = None,
    updated_at: str | None = None,
    body_sha256: str | None = None,
    listing_mode: str | None = None,
    freshness_ttl_s: int | None = None,
    fence: EpochFence | None = None,
    expected_epoch: int | None = None,
) -> dict[str, Any]:
    """Atomically publish the full projection tree for one board and return `meta`."""
    board_dir = Path(board_dir)
    board = job.board if job is not None else _board_name_from_dir(board_dir)
    transition = ProjectionTransition(
        board=board,
        store=board_dir.parent,
        parquet_path=board_dir / "rows.parquet",
        rows=rows,
        expected_epoch=expected_epoch,
        fence=fence,
        job=job,
        body_sha256=body_sha256,
        listing_mode=listing_mode,
        freshness_ttl_s=freshness_ttl_s,
        updated_at=updated_at,
        board_dir=board_dir,
    )
    return transition.commit()


class OfflineReadView:
    """Strictly non-creating, non-repairing `cache_only` projection reader."""

    def __init__(
        self, store: Path | str, body_store: BodyStore | None = None
    ) -> None:
        self.store = Path(store)
        self.body_store = (
            body_store if body_store is not None else BodyStore(self.store)
        )

    def _find_board_dir(self, board: str) -> Path | None:
        if not self.store.is_dir():
            return None
        for candidate in (self.store / board, self.store / f"board={board}"):
            if candidate.is_dir():
                return candidate
        return None

    @staticmethod
    def _validate_meta(payload: Any, path: Path) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise ProjectionCorruptError(f"meta.json at {path} is not a JSON object")
        missing = sorted(_REQUIRED_META_KEYS - set(payload.keys()))
        if missing:
            raise ProjectionCorruptError(
                f"meta.json at {path} missing required keys: {missing}"
            )
        row_count = payload.get("row_count")
        if not isinstance(row_count, int) or isinstance(row_count, bool) or row_count < 0:
            raise ProjectionCorruptError(
                f"meta.json at {path} has invalid row_count: {row_count!r}"
            )
        if not isinstance(payload.get("board"), str) or not payload["board"]:
            raise ProjectionCorruptError(f"meta.json at {path} has invalid board name")
        return payload

    def _read_meta_file(self, meta_path: Path) -> dict[str, Any]:
        try:
            payload = json.loads(meta_path.read_text(encoding="utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProjectionCorruptError(
                f"malformed meta.json at {meta_path}: {exc}"
            ) from exc
        return self._validate_meta(payload, meta_path)

    def list_boards(self) -> list[dict[str, Any]]:
        """Read all committed board `meta.json` descriptors strictly read-only."""
        if not self.store.is_dir():
            return []
        projected: list[tuple[str, str, dict[str, Any]]] = []
        for entry in sorted(self.store.iterdir()):
            if not entry.is_dir():
                continue
            if entry.name == BODIES_DIRNAME or entry.name.startswith("."):
                continue
            meta_path = entry / META_FILENAME
            if not meta_path.is_file():
                continue
            meta = self._read_meta_file(meta_path)
            projected.append((str(meta["board"]), str(meta_path), meta))
        projected.sort(key=lambda item: (item[0], item[1]))
        return [item[2] for item in projected]

    def read_board_meta(self, board: str) -> dict[str, Any]:
        """Read one board's `meta.json`; raises OfflineMissError or ProjectionCorruptError."""
        board_dir = self._find_board_dir(board)
        if board_dir is None:
            raise OfflineMissError(f"projected board {board!r} not found in {self.store}")
        meta_path = board_dir / META_FILENAME
        if not meta_path.is_file():
            raise OfflineMissError(f"meta.json not found for board {board!r}")
        return self._read_meta_file(meta_path)

    def read_latest_jsonl(
        self, board: str, limit: int | None = None
    ) -> list[dict[str, Any]]:
        """Read `latest.jsonl` without PyArrow; raises OfflineMissError or ProjectionCorruptError."""
        board_dir = self._find_board_dir(board)
        if board_dir is None:
            raise OfflineMissError(f"projected board {board!r} not found in {self.store}")
        latest_path = board_dir / LATEST_FILENAME
        if not latest_path.is_file():
            raise OfflineMissError(f"latest.jsonl not found for board {board!r}")
        try:
            text = latest_path.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            raise ProjectionCorruptError(
                f"malformed UTF-8 in latest.jsonl at {latest_path}: {exc}"
            ) from exc
        rows: list[dict[str, Any]] = []
        for lineno, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ProjectionCorruptError(
                    f"malformed JSONL at {latest_path}:{lineno}: {exc}"
                ) from exc
            if not isinstance(item, dict):
                raise ProjectionCorruptError(
                    f"expected JSON object at {latest_path}:{lineno}"
                )
            rows.append(item)
            if limit is not None and len(rows) >= limit:
                break
        return rows

    def read_by_date(self, board: str) -> dict[str, Any]:
        """Read `by_date/index.json`; raises OfflineMissError or ProjectionCorruptError."""
        board_dir = self._find_board_dir(board)
        if board_dir is None:
            raise OfflineMissError(f"projected board {board!r} not found in {self.store}")
        index_path = board_dir / BY_DATE_DIR / BY_DATE_INDEX
        if not index_path.is_file():
            raise OfflineMissError(f"by_date/index.json not found for board {board!r}")
        try:
            payload = json.loads(index_path.read_text(encoding="utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProjectionCorruptError(
                f"malformed by_date/index.json at {index_path}: {exc}"
            ) from exc
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("dates"), dict)
            or not isinstance(payload.get("board"), str)
        ):
            raise ProjectionCorruptError(
                f"invalid by_date/index.json schema at {index_path}"
            )
        return payload

    def read_body(self, sha256: str) -> Any:
        """Read and verify a raw body JSON payload strictly read-only."""
        return self.body_store.get_json(sha256)


def list_projected_boards(root: Path) -> list[dict[str, Any]]:
    """Read every projected `meta.json` under `root` strictly read-only."""
    root = Path(root)
    if not root.exists():
        return []
    view = OfflineReadView(root)
    projected: list[tuple[str, str, dict[str, Any]]] = []
    for path in sorted(root.rglob(META_FILENAME)):
        if not path.is_file():
            continue
        if BODIES_DIRNAME in path.relative_to(root).parts:
            continue
        payload = view._read_meta_file(path)
        projected.append((str(payload.get("board") or ""), str(path), payload))
    projected.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in projected]
