"""Lake-style governance primitives for hot-crawler.

Provides three offline-verifiable governance layers aligned with CNEquity and TDXCLI-rs:
1. Three-state SQLite CoverageLedger (Expected / Covered / Attempted + known_lost)
   and pure offline gap planner.
2. Pre-commit shadow/blocking PublicationGate separating hard data contradictions
   from coverage-only gaps, with `_quarantine/` isolation.
3. Versioned PyArrow schema contract snapshots (`contracts/schema_v1.json`) and
   breaking-change diff/verification.
"""

from __future__ import annotations

import hashlib
import json
import math
import shutil
import sqlite3
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

from hot_crawler.schema import CORPUS_SCHEMA, HOT_SCHEMA

VALID_OUTCOMES = frozenset({"ok", "empty", "partial", "error", "known_lost"})
VALID_GATE_MODES = frozenset({"off", "shadow", "block"})


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256_json(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


# ---------------------------------------------------------------------------
# 1. Three-state Coverage Ledger + Offline Gap Planner
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class AttemptResult:
    dataset: str
    unit_key: str
    outcome: str
    consecutive_empty: int
    promoted_to_known_lost: bool


@dataclass(frozen=True)
class GapItem:
    unit_key: str
    category: str
    attempt_count: int
    last_outcome: str | None
    observed_rows: int | None
    expected_rows: int | None


@dataclass(frozen=True)
class GapPlan:
    dataset: str
    expected_total: int
    covered_total: int
    known_lost_total: int
    actionable_gap_total: int
    coverage_ratio: float
    pending_never_attempted: list[GapItem]
    retry_partial: list[GapItem]
    retry_error: list[GapItem]
    retry_unconfirmed_empty: list[GapItem]


class CoverageLedger:
    """SQLite-backed three-state coverage ledger (`_manifest/coverage_ledger.sqlite`)."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.db_path = self.root / "_manifest" / "coverage_ledger.sqlite"
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path))
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS expected_units (
                dataset TEXT NOT NULL,
                unit_key TEXT NOT NULL,
                expected_rows INTEGER,
                registered_at TEXT NOT NULL,
                PRIMARY KEY (dataset, unit_key)
            );
            CREATE TABLE IF NOT EXISTS covered_units (
                dataset TEXT NOT NULL,
                unit_key TEXT NOT NULL,
                row_count INTEGER NOT NULL,
                file_digest TEXT,
                covered_at TEXT NOT NULL,
                PRIMARY KEY (dataset, unit_key)
            );
            CREATE TABLE IF NOT EXISTS attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dataset TEXT NOT NULL,
                unit_key TEXT NOT NULL,
                outcome TEXT NOT NULL,
                observed_rows INTEGER,
                expected_rows INTEGER,
                source TEXT NOT NULL,
                detail TEXT,
                attempted_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_attempts_ds_unit
                ON attempts(dataset, unit_key, id DESC);
            CREATE TABLE IF NOT EXISTS known_lost (
                dataset TEXT NOT NULL,
                unit_key TEXT NOT NULL,
                reason TEXT NOT NULL,
                evidence TEXT,
                consecutive_empty INTEGER NOT NULL DEFAULT 0,
                confirmed_at TEXT NOT NULL,
                PRIMARY KEY (dataset, unit_key)
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "CoverageLedger":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def register_expected(
        self, dataset: str, unit_keys: Iterable[str], expected_rows: int | None = None
    ) -> int:
        now = _utc_now()
        count = 0
        with self._conn:
            for key in unit_keys:
                clean = key.strip()
                if not clean:
                    continue
                self._conn.execute(
                    """
                    INSERT INTO expected_units(dataset, unit_key, expected_rows, registered_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(dataset, unit_key) DO UPDATE SET
                        expected_rows = COALESCE(excluded.expected_rows, expected_units.expected_rows)
                    """,
                    (dataset, clean, expected_rows, now),
                )
                count += 1
        return count

    def mark_covered(
        self, dataset: str, unit_key: str, row_count: int, file_digest: str | None = None
    ) -> None:
        now = _utc_now()
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO covered_units(dataset, unit_key, row_count, file_digest, covered_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(dataset, unit_key) DO UPDATE SET
                    row_count = excluded.row_count,
                    file_digest = excluded.file_digest,
                    covered_at = excluded.covered_at
                """,
                (dataset, unit_key, row_count, file_digest, now),
            )
            self._conn.execute(
                "DELETE FROM known_lost WHERE dataset = ? AND unit_key = ?",
                (dataset, unit_key),
            )

    def _consecutive_empty(self, dataset: str, unit_key: str) -> int:
        cur = self._conn.execute(
            "SELECT outcome FROM attempts WHERE dataset = ? AND unit_key = ? ORDER BY id DESC",
            (dataset, unit_key),
        )
        streak = 0
        for (outcome,) in cur:
            if outcome == "empty":
                streak += 1
            else:
                break
        return streak

    def record_attempt(
        self,
        dataset: str,
        unit_key: str,
        outcome: str,
        *,
        observed_rows: int | None = None,
        expected_rows: int | None = None,
        source: str = "hot-crawler",
        detail: str | None = None,
        confirmation_window: int = 3,
    ) -> AttemptResult:
        norm = outcome.strip().lower()
        if norm not in VALID_OUTCOMES:
            raise ValueError(f"invalid attempt outcome {outcome!r}; expected one of {sorted(VALID_OUTCOMES)}")
        window = max(1, int(confirmation_window))
        now = _utc_now()
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO attempts(dataset, unit_key, outcome, observed_rows, expected_rows, source, detail, attempted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (dataset, unit_key, norm, observed_rows, expected_rows, source, detail, now),
            )

        if norm == "ok":
            self.mark_covered(dataset, unit_key, observed_rows or 0)
            return AttemptResult(dataset, unit_key, norm, 0, False)

        streak = self._consecutive_empty(dataset, unit_key)
        promoted = False
        if norm == "known_lost" or (norm == "empty" and streak >= window):
            reason = (detail or "explicit_known_lost") if norm == "known_lost" else "confirmed_empty_window"
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO known_lost(dataset, unit_key, reason, evidence, consecutive_empty, confirmed_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dataset, unit_key) DO UPDATE SET
                        reason = excluded.reason,
                        evidence = excluded.evidence,
                        consecutive_empty = excluded.consecutive_empty,
                        confirmed_at = excluded.confirmed_at
                    """,
                    (dataset, unit_key, reason, detail, streak, now),
                )
            promoted = True
        return AttemptResult(dataset, unit_key, norm, streak, promoted)

    def plan(self, dataset: str) -> GapPlan:
        """Pure offline planner: Expected - Covered - KnownLost."""
        expected = dict(
            self._conn.execute(
                "SELECT unit_key, expected_rows FROM expected_units WHERE dataset = ? ORDER BY unit_key",
                (dataset,),
            ).fetchall()
        )
        covered = {
            row[0]
            for row in self._conn.execute(
                "SELECT unit_key FROM covered_units WHERE dataset = ?", (dataset,)
            )
        }
        known_lost = {
            row[0]
            for row in self._conn.execute(
                "SELECT unit_key FROM known_lost WHERE dataset = ?", (dataset,)
            )
        }

        pending: list[GapItem] = []
        retry_partial: list[GapItem] = []
        retry_error: list[GapItem] = []
        retry_empty: list[GapItem] = []

        for unit_key, exp_rows in expected.items():
            if unit_key in covered or unit_key in known_lost:
                continue
            count = self._conn.execute(
                "SELECT COUNT(*) FROM attempts WHERE dataset = ? AND unit_key = ?",
                (dataset, unit_key),
            ).fetchone()[0]
            latest = self._conn.execute(
                """
                SELECT outcome, observed_rows FROM attempts
                WHERE dataset = ? AND unit_key = ?
                ORDER BY id DESC LIMIT 1
                """,
                (dataset, unit_key),
            ).fetchone()

            if latest is None:
                pending.append(GapItem(unit_key, "pending_never_attempted", count, None, None, exp_rows))
            elif latest[0] == "partial":
                retry_partial.append(GapItem(unit_key, "retry_partial", count, latest[0], latest[1], exp_rows))
            elif latest[0] == "empty":
                retry_empty.append(GapItem(unit_key, "retry_unconfirmed_empty", count, latest[0], latest[1], exp_rows))
            else:
                retry_error.append(GapItem(unit_key, "retry_error", count, latest[0], latest[1], exp_rows))

        expected_total = len(expected)
        covered_total = sum(1 for k in expected if k in covered)
        known_lost_total = sum(1 for k in expected if k not in covered and k in known_lost)
        actionable = len(pending) + len(retry_partial) + len(retry_error) + len(retry_empty)
        denom = max(0, expected_total - known_lost_total)
        ratio = 1.0 if denom == 0 else covered_total / denom

        return GapPlan(
            dataset=dataset,
            expected_total=expected_total,
            covered_total=covered_total,
            known_lost_total=known_lost_total,
            actionable_gap_total=actionable,
            coverage_ratio=ratio,
            pending_never_attempted=pending,
            retry_partial=retry_partial,
            retry_error=retry_error,
            retry_unconfirmed_empty=retry_empty,
        )


# ---------------------------------------------------------------------------
# 2. Pre-Commit Shadow / Blocking Publication Gate + _quarantine/ Isolation
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class GateFinding:
    rule_id: str
    failure_class: str  # "contradiction" | "coverage_only"
    count: int
    sample: str


@dataclass
class PublicationGateReport:
    dataset: str
    mode: str
    verdict: str  # "usable" | "unproven" | "failing"
    action: str
    rows_audited: int
    contradiction_count: int
    coverage_only_count: int
    findings: list[GateFinding] = field(default_factory=list)
    quarantine_dir: str | None = None
    evaluated_at: str = field(default_factory=_utc_now)


def evaluate_publication_gate(
    dataset: str,
    records: Sequence[dict[str, Any]],
    *,
    lake_root: Path,
    mode: str = "shadow",
    min_expected_rows: int | None = None,
    candidate_artifact: Path | None = None,
) -> PublicationGateReport:
    """Audit candidate hot-crawler records and apply off/shadow/block quarantine policy."""
    norm_mode = mode.strip().lower()
    if norm_mode not in VALID_GATE_MODES:
        raise ValueError(f"invalid gate mode {mode!r}; expected off|shadow|block")

    findings: list[GateFinding] = []
    missing_key_count = 0
    missing_key_sample = ""
    neg_metric_count = 0
    neg_metric_sample = ""
    non_finite_count = 0
    non_finite_sample = ""
    dup_key_count = 0
    dup_key_sample = ""
    inferred_ts_count = 0
    seen: set[tuple[str, str, str]] = set()

    for idx, rec in enumerate(records):
        board = str(rec.get("board") or "").strip()
        code = str(rec.get("code") or "").strip()
        url = str(rec.get("url") or "").strip()
        if not board or not (code or url):
            missing_key_count += 1
            if not missing_key_sample:
                missing_key_sample = f"row#{idx}: board={board!r}, code={code!r}, url={url!r}"
        else:
            key = (board, code, url)
            if key in seen:
                dup_key_count += 1
                if not dup_key_sample:
                    dup_key_sample = f"{board}:{code}:{url}"
            else:
                seen.add(key)

        for counter in ("likes", "comments", "shares", "plays", "n_img", "total_tokens"):
            val = rec.get(counter)
            if val is not None and isinstance(val, (int, float)) and val < 0:
                neg_metric_count += 1
                if not neg_metric_sample:
                    neg_metric_sample = f"row#{idx}: {counter}={val}"

        for flt in ("close", "volume", "amount", "ratio", "input_price", "output_price"):
            val = rec.get(flt)
            if isinstance(val, float) and not math.isfinite(val):
                non_finite_count += 1
                if not non_finite_sample:
                    non_finite_sample = f"row#{idx}: {flt}={val}"

        if rec.get("timestamp_inferred") is True:
            inferred_ts_count += 1

    if missing_key_count:
        findings.append(GateFinding("record.missing_identity_key", "contradiction", missing_key_count, missing_key_sample))
    if dup_key_count:
        findings.append(GateFinding("record.duplicate_identity_key", "contradiction", dup_key_count, dup_key_sample))
    if neg_metric_count:
        findings.append(GateFinding("record.negative_counter", "contradiction", neg_metric_count, neg_metric_sample))
    if non_finite_count:
        findings.append(GateFinding("record.non_finite_float", "contradiction", non_finite_count, non_finite_sample))

    rows_audited = len(records)
    if rows_audited == 0:
        findings.append(GateFinding("coverage.empty_batch", "coverage_only", 1, "0 records audited"))
    elif min_expected_rows is not None and rows_audited < min_expected_rows:
        findings.append(
            GateFinding(
                "coverage.below_min_rows",
                "coverage_only",
                min_expected_rows - rows_audited,
                f"observed {rows_audited} < expected_min {min_expected_rows}",
            )
        )
    if inferred_ts_count > 0:
        findings.append(
            GateFinding(
                "coverage.timestamp_inferred_present",
                "coverage_only",
                inferred_ts_count,
                f"{inferred_ts_count}/{rows_audited} row(s) have timestamp_inferred=True",
            )
        )

    contradictions = sum(1 for f in findings if f.failure_class == "contradiction")
    coverage_only = sum(1 for f in findings if f.failure_class == "coverage_only")
    if contradictions > 0:
        verdict = "failing"
    elif coverage_only > 0 or rows_audited == 0:
        verdict = "unproven"
    else:
        verdict = "usable"

    report = PublicationGateReport(
        dataset=dataset,
        mode=norm_mode,
        verdict=verdict,
        action="evaluated",
        rows_audited=rows_audited,
        contradiction_count=contradictions,
        coverage_only_count=coverage_only,
        findings=findings,
    )

    safe_ds = dataset.replace("/", "_").replace("\\", "_").replace(":", "_")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + _sha256_json(asdict(report))[:8]

    if norm_mode == "off":
        report.action = "allowed_gate_off"
    elif norm_mode == "shadow":
        if verdict != "usable":
            qdir = Path(lake_root) / "_quarantine" / safe_ds / run_id
            qdir.mkdir(parents=True, exist_ok=True)
            report.quarantine_dir = str(qdir)
            report.action = "allowed_shadow_logged"
            (qdir / "shadow_audit_report.json").write_text(
                json.dumps(asdict(report), indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
            )
        else:
            report.action = "allowed_usable"
    else:  # block
        if verdict == "failing":
            qdir = Path(lake_root) / "_quarantine" / safe_ds / run_id
            qdir.mkdir(parents=True, exist_ok=True)
            if candidate_artifact is not None and Path(candidate_artifact).is_file():
                shutil.copy2(candidate_artifact, qdir / Path(candidate_artifact).name)
            report.quarantine_dir = str(qdir)
            report.action = "blocked_quarantined"
            (qdir / "quarantine_audit_report.json").write_text(
                json.dumps(asdict(report), indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
            )
        elif verdict == "unproven":
            report.action = "allowed_unproven_coverage_only"
        else:
            report.action = "allowed_usable"

    return report


# ---------------------------------------------------------------------------
# 3. Versioned PyArrow Schema Contracts + Breaking-Change Checker
# ---------------------------------------------------------------------------

def build_schema_contract(version: str = "v1") -> dict[str, Any]:
    schemas: dict[str, Any] = {}
    for name, pa_schema in (("corpus_row", CORPUS_SCHEMA), ("hot_row", HOT_SCHEMA)):
        schemas[name] = {
            "columns": [
                {"name": f.name, "data_type": str(f.type), "nullable": bool(f.nullable)}
                for f in pa_schema
            ]
        }
    return {
        "contract_version": version,
        "schemas": schemas,
        "sha256": _sha256_json(schemas),
    }


def diff_schema_contracts(baseline: dict[str, Any], current: dict[str, Any]) -> dict[str, Any]:
    breaking: list[dict[str, Any]] = []
    additive: list[dict[str, Any]] = []

    base_schemas = baseline.get("schemas", {})
    curr_schemas = current.get("schemas", {})

    for name, base_tbl in base_schemas.items():
        if name not in curr_schemas:
            breaking.append({"schema": name, "column": None, "kind": "schema_removed"})
            continue
        base_cols = {c["name"]: c for c in base_tbl.get("columns", [])}
        curr_cols = {c["name"]: c for c in curr_schemas[name].get("columns", [])}

        for col_name, bcol in base_cols.items():
            if col_name not in curr_cols:
                breaking.append({"schema": name, "column": col_name, "kind": "column_removed"})
                continue
            ccol = curr_cols[col_name]
            if bcol["data_type"] != ccol["data_type"]:
                breaking.append(
                    {
                        "schema": name,
                        "column": col_name,
                        "kind": "column_type_changed",
                        "from": bcol["data_type"],
                        "to": ccol["data_type"],
                    }
                )
            if bcol["nullable"] and not ccol["nullable"]:
                breaking.append({"schema": name, "column": col_name, "kind": "nullability_tightened"})
        for col_name in curr_cols:
            if col_name not in base_cols:
                additive.append({"schema": name, "column": col_name, "kind": "column_added"})

    for name in curr_schemas:
        if name not in base_schemas:
            additive.append({"schema": name, "column": None, "kind": "schema_added"})

    return {
        "compatible": len(breaking) == 0,
        "breaking_count": len(breaking),
        "additive_count": len(additive),
        "breaking_changes": breaking,
        "additive_changes": additive,
    }
