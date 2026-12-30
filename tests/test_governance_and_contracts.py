"""Offline verification for CNEquity-inspired governance & schema contracts."""

from __future__ import annotations

import copy
import json
from pathlib import Path

from hot_crawler.governance import (
    CoverageLedger,
    build_schema_contract,
    diff_schema_contracts,
    evaluate_publication_gate,
)

ROOT = Path(__file__).resolve().parent.parent


def test_coverage_ledger_confirmation_window_and_offline_plan(tmp_path: Path) -> None:
    with CoverageLedger(tmp_path) as ledger:
        assert ledger.register_expected("hot_board", ["b1", "b2", "b3", "b4"], expected_rows=50) == 4
        ledger.record_attempt("hot_board", "b1", "ok", observed_rows=50)
        ledger.record_attempt("hot_board", "b2", "partial", observed_rows=10, expected_rows=50)
        assert not ledger.record_attempt("hot_board", "b3", "empty", observed_rows=0, confirmation_window=2).promoted_to_known_lost
        res = ledger.record_attempt("hot_board", "b3", "empty", observed_rows=0, confirmation_window=2)
        assert res.promoted_to_known_lost
        assert res.consecutive_empty == 2

        plan = ledger.plan("hot_board")
        assert plan.expected_total == 4
        assert plan.covered_total == 1
        assert plan.known_lost_total == 1
        assert plan.actionable_gap_total == 2
        assert [g.unit_key for g in plan.pending_never_attempted] == ["b4"]
        assert [g.unit_key for g in plan.retry_partial] == ["b2"]


def test_publication_gate_separates_contradiction_from_coverage_only(tmp_path: Path) -> None:
    artifact = tmp_path / "candidate.parquet"
    artifact.write_bytes(b"placeholder")

    # Contradiction: duplicate identity key + negative counter -> failing + quarantined under block
    bad_rows = [
        {"board": "eastmoney", "code": "600519", "url": "https://ex/1", "likes": -3},
        {"board": "eastmoney", "code": "600519", "url": "https://ex/1", "likes": 1},
    ]
    blocked = evaluate_publication_gate(
        "hot_board", bad_rows, lake_root=tmp_path, mode="block", candidate_artifact=artifact
    )
    assert blocked.verdict == "failing"
    assert blocked.action == "blocked_quarantined"
    assert blocked.contradiction_count == 2
    assert blocked.quarantine_dir is not None
    assert (Path(blocked.quarantine_dir) / "quarantine_audit_report.json").is_file()
    assert (Path(blocked.quarantine_dir) / "candidate.parquet").is_file()

    # Shadow mode logs contradiction without blocking
    shadow = evaluate_publication_gate("hot_board", bad_rows, lake_root=tmp_path, mode="shadow")
    assert shadow.verdict == "failing"
    assert shadow.action == "allowed_shadow_logged"
    assert (Path(shadow.quarantine_dir) / "shadow_audit_report.json").is_file()

    # CoverageOnly: valid row below min_expected_rows -> unproven, NOT blocked
    sparse_rows = [
        {"board": "eastmoney", "code": "600519", "url": "https://ex/1", "likes": 5, "timestamp_inferred": True}
    ]
    sparse = evaluate_publication_gate(
        "hot_board", sparse_rows, lake_root=tmp_path, mode="block", min_expected_rows=10
    )
    assert sparse.verdict == "unproven"
    assert sparse.contradiction_count == 0
    assert sparse.coverage_only_count == 2
    assert sparse.action == "allowed_unproven_coverage_only"


def test_committed_schema_contract_matches_live_and_catches_breaking_drift() -> None:
    committed = json.loads((ROOT / "contracts" / "schema_v1.json").read_text(encoding="utf-8"))
    live = build_schema_contract("v1")
    diff = diff_schema_contracts(committed, live)
    assert diff["compatible"] is True
    assert diff["breaking_count"] == 0
    assert diff["additive_count"] == 0
    assert committed["sha256"] == live["sha256"]

    broken = copy.deepcopy(live)
    broken["schemas"]["hot_row"]["columns"] = [
        c for c in broken["schemas"]["hot_row"]["columns"] if c["name"] != "timestamp_inferred"
    ]
    bad_diff = diff_schema_contracts(committed, broken)
    assert bad_diff["compatible"] is False
    assert bad_diff["breaking_count"] == 1
    assert bad_diff["breaking_changes"][0]["kind"] == "column_removed"
