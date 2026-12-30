"""Tests for Runner governance hooks (PublicationGate + CoverageLedger)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hot_crawler import (
    CoverageLedger,
    Job,
    MemoryTelemetrySink,
    Runner,
)
from hot_crawler.store import load_rows


class _StubTransport:
    def __init__(self, payloads: list[dict | list]) -> None:
        self._payloads = list(payloads)
        self.calls = 0

    def payload(self, argv: list[str], timeout: int) -> dict | list:
        idx = min(self.calls, len(self._payloads) - 1)
        self.calls += 1
        return self._payloads[idx]


def _make_job(
    job_id: str = "demo_hot",
    board: str = "demo_board",
    *,
    date: str = "source",
    date_in_url: bool = False,
) -> Job:
    return Job(
        id=job_id,
        board=board,
        argv=["demo", "hot"],
        records="items",
        key="id",
        date=date,
        date_in_url=date_in_url,
        fields={
            "title": "title",
            "url": "url",
            "likes": "likes",
            "date": "created_at",
        },
    )


def test_runner_gate_off_preserves_legacy_behavior(tmp_path: Path) -> None:
    transport = _StubTransport(
        [
            {
                "items": [
                    {
                        "id": "a1",
                        "title": "ok item",
                        "url": "https://example.test/a1",
                        "likes": 12,
                        "created_at": "2026-04-01T10:00:00+08:00",
                    }
                ]
            }
        ]
    )
    runner = Runner(transport=transport, store=tmp_path)
    result = runner.run_job(_make_job())
    assert result.status == "success"
    assert result.gate_report is None
    assert result.quarantined is False
    d = result.as_dict()
    assert "gate" not in d
    assert "quarantined" not in d
    assert not (tmp_path / "_manifest" / "coverage_ledger.sqlite").exists()


def test_runner_invalid_gate_mode_raises(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="invalid gate_mode"):
        Runner(store=tmp_path, gate_mode="strict")


def test_runner_block_mode_quarantines_hard_contradiction_without_writing_parquet(
    tmp_path: Path,
) -> None:
    # Duplicate identity keys (code+url) trigger a hard contradiction in PublicationGate.
    transport = _StubTransport(
        [
            {
                "items": [
                    {
                        "id": "dup1",
                        "title": "first",
                        "url": "https://example.test/dup1",
                        "likes": 5,
                        "created_at": "2026-04-01T10:00:00+08:00",
                    },
                    {
                        "id": "dup1",
                        "title": "duplicate",
                        "url": "https://example.test/dup1",
                        "likes": 6,
                        "created_at": "2026-04-01T10:01:00+08:00",
                    },
                ]
            }
        ]
    )
    sink = MemoryTelemetrySink()
    hook_calls: list[tuple[str, bool, str]] = []
    ledger = CoverageLedger(tmp_path)
    ledger.register_expected("demo_board", ["demo_hot"])
    runner = Runner(
        transport=transport,
        store=tmp_path / "lake",
        governance_root=tmp_path,
        gate_mode="block",
        coverage_ledger=ledger,
        telemetry=sink,
        on_governance=lambda job, res, rep: hook_calls.append(
            (job.id, res.quarantined, rep.action if rep else "")
        ),
    )

    result = runner.run_job(_make_job())
    assert result.quarantined is True
    assert result.gate_report is not None
    assert result.gate_report.verdict == "failing"
    assert result.gate_report.action == "blocked_quarantined"
    assert result.gate_report.quarantine_dir is not None

    qdir = Path(result.gate_report.quarantine_dir)
    assert (qdir / "quarantine_audit_report.json").is_file()
    qrows = (qdir / "quarantined_rows.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(qrows) == 2
    assert json.loads(qrows[0])["url"] == "https://example.test/dup1"
    assert json.loads(qrows[0])["code"] == json.loads(qrows[1])["code"]

    # Main lake must NOT contain the quarantined batch.
    assert not (tmp_path / "lake" / "demo_board").exists()
    assert hook_calls == [("demo_hot", True, "blocked_quarantined")]

    # Ledger recorded an error attempt for the quarantined unit.
    plan = ledger.plan("demo_board")
    assert plan.covered_total == 0
    assert len(plan.retry_error) == 1
    assert plan.retry_error[0].unit_key == "demo_hot"
    assert any(e["event"] == "governance_gate_evaluated" for e in sink.events)
    ledger.close()


def test_runner_shadow_mode_logs_contradiction_but_commits_parquet(
    tmp_path: Path,
) -> None:
    transport = _StubTransport(
        [
            {
                "items": [
                    {
                        "id": "dup2",
                        "title": "one",
                        "url": "https://example.test/dup2",
                        "likes": 1,
                        "created_at": "2026-04-01T10:00:00+08:00",
                    },
                    {
                        "id": "dup2",
                        "title": "two",
                        "url": "https://example.test/dup2",
                        "likes": 2,
                        "created_at": "2026-04-01T10:01:00+08:00",
                    },
                ]
            }
        ]
    )
    runner = Runner(
        transport=transport,
        store=tmp_path / "lake",
        governance_root=tmp_path,
        gate_mode="shadow",
    )
    result = runner.run_job(_make_job())
    assert result.quarantined is False
    assert result.gate_report is not None
    assert result.gate_report.verdict == "failing"
    assert result.gate_report.action == "allowed_shadow_logged"
    assert result.gate_report.quarantine_dir is not None
    assert (Path(result.gate_report.quarantine_dir) / "shadow_audit_report.json").is_file()
    saved = load_rows("demo_board", tmp_path / "lake")
    assert len(saved) >= 1


def test_runner_block_mode_allows_coverage_only_and_tracks_known_lost(
    tmp_path: Path,
) -> None:
    # 1) Missing created_at -> timestamp_inferred=True (coverage_only, NOT blocked in block mode)
    t_inferred = _StubTransport(
        [
            {
                "items": [
                    {
                        "id": "inf1",
                        "title": "no timestamp",
                        "url": "https://example.test/2026-04-01/inf1",
                        "likes": 3,
                    }
                ]
            }
        ]
    )
    ledger = CoverageLedger(tmp_path)
    ledger.register_expected("demo_board", ["demo_hot", "empty_job"])

    r_inferred = Runner(
        transport=t_inferred,
        store=tmp_path / "lake",
        governance_root=tmp_path,
        gate_mode="block",
        coverage_ledger=ledger,
        confirmation_window=2,
    )
    res_inf = r_inferred.run_job(_make_job("demo_hot", "demo_board", date="source", date_in_url=True))
    assert res_inf.quarantined is False
    assert res_inf.gate_report is not None
    assert res_inf.gate_report.verdict == "unproven"
    assert res_inf.gate_report.action == "allowed_unproven_coverage_only"

    # 2) Two consecutive empty runs promote unit to known_lost under confirmation_window=2
    t_empty = _StubTransport([{"items": []}, {"items": []}])
    r_empty = Runner(
        transport=t_empty,
        store=tmp_path / "lake",
        governance_root=tmp_path,
        gate_mode="block",
        coverage_ledger=ledger,
        confirmation_window=2,
    )
    job_empty = _make_job("empty_job", "demo_board")
    r_empty.run_job(job_empty)
    plan1 = ledger.plan("demo_board")
    assert plan1.known_lost_total == 0
    assert len(plan1.retry_unconfirmed_empty) == 1

    r_empty.run_job(job_empty)
    plan2 = ledger.plan("demo_board")
    assert plan2.covered_total == 1
    assert plan2.known_lost_total == 1
    assert plan2.actionable_gap_total == 0
    assert plan2.coverage_ratio == 1.0
    ledger.close()
