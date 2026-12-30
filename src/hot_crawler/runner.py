"""Run jobs and report what came back.

One job is a list of keywords; each keyword is one OpenCLI call. The calls
run concurrently when asked for, but every result is collected into plain
data before anything is written, so the result of a job never depends on the
order the calls finished in.

Concurrency lives in this module's `Runner` instance: the seat limit, the
keyword fan-out and the calendar lookup are all fields, not module globals.
"""

from __future__ import annotations

import subprocess
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
import json
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from threading import Lock, Semaphore
from typing import Any

from .body_store import BodyStore
from .governance import (
    CoverageLedger,
    PublicationGateReport,
    VALID_GATE_MODES,
    evaluate_publication_gate,
)
from .grants import GrantDeniedError, GrantPolicy, check_job_grants
from .jobs import Job
from .payload import extract_records
from .projection import (
    EpochFence,
    META_FILENAME,
    OfflineReadView,
    ProjectionTransition,
    _read_disk_epoch,
)
from .records import FieldMap, build_rows
from .store import save_rows
from .transport import OpenCliRunner

KeywordState = str  # "success" | "empty" | "failed"
OnRecordsCallback = Callable[
    [Job, str, list[dict] | None, list[str], Exception | None], None
]
OnGovernanceCallback = Callable[
    [Job, "JobResult", PublicationGateReport | None], None
]


class MissingMarketData(ValueError):
    """The adapter returned a valid empty list where prices were expected."""


@dataclass
class KeywordOutcome:
    """What one keyword produced."""

    keyword: str
    state: KeywordState
    rows: list[dict] = field(default_factory=list)
    records: int = 0
    rejected: int = 0
    error: str | None = None
    body_sha256: str | None = None
    fetch_ms: float = 0.0
    body_store_ms: float = 0.0
    parse_ms: float = 0.0

    @property
    def row_count(self) -> int:
        return len(self.rows)


@dataclass
class JobResult:
    """The outcome of one job.

    `status` is derived from the keyword outcomes, so it cannot disagree with
    the per-keyword states it is computed from.
    """

    id: str
    board: str
    outcomes: list[KeywordOutcome] = field(default_factory=list)
    body_sha256: str | None = None
    from_cache: bool = False
    gate_report: PublicationGateReport | None = None
    quarantined: bool = False

    @property
    def rows(self) -> int:
        return sum(outcome.row_count for outcome in self.outcomes)

    @property
    def records(self) -> int:
        return sum(outcome.records for outcome in self.outcomes)

    @property
    def errors(self) -> dict[str, str]:
        return {
            outcome.keyword: outcome.error
            for outcome in self.outcomes
            if outcome.state == "failed" and outcome.error
        }

    @property
    def rejected(self) -> dict[str, int]:
        return {
            outcome.keyword: outcome.rejected
            for outcome in self.outcomes
            if outcome.rejected
        }

    @property
    def status(self) -> str:
        """success, empty, partial or failed, derived from the outcomes."""
        if not self.outcomes:
            return "failed"
        failed = [outcome for outcome in self.outcomes if outcome.state == "failed"]
        if len(failed) == len(self.outcomes):
            return "failed"
        if failed or self.rejected:
            return "partial"
        return "success" if self.rows else "empty"

    def as_dict(self) -> dict:
        payload: dict = {
            "id": self.id,
            "board": self.board,
            "rows": self.rows,
            "status": self.status,
            "errors": self.errors,
            "rejected": self.rejected,
        }
        if len(self.outcomes) > 1 or (self.outcomes and self.outcomes[0].keyword):
            payload.update(
                keywords=[outcome.keyword for outcome in self.outcomes],
                rows_per_keyword={
                    outcome.keyword: outcome.row_count for outcome in self.outcomes
                },
                status_per_keyword={
                    outcome.keyword: outcome.state for outcome in self.outcomes
                },
            )
        else:
            payload["records"] = self.records
        if self.body_sha256 is not None:
            payload["body_sha256"] = self.body_sha256
        if self.from_cache:
            payload["from_cache"] = True
        if self.gate_report is not None:
            payload["gate"] = asdict(self.gate_report)
        if self.quarantined:
            payload["quarantined"] = True
        return payload


class Runner:
    """Runs jobs with an explicit seat limit, transport, grant policy, and body store."""

    def __init__(
        self,
        transport: OpenCliRunner | None = None,
        seats: int = 4,
        keyword_workers: int = 4,
        job_workers: int = 1,
        calendar: Callable[[], str] | None = None,
        on_records: OnRecordsCallback | None = None,
        grant_policy: GrantPolicy | None = None,
        body_store: BodyStore | None = None,
        telemetry: Any = None,
        cache_only: bool = False,
        epoch_fence: EpochFence | None = None,
        store: Path | str | None = None,
        jobs: list[Job] | dict[str, Job] | None = None,
        governance_root: Path | str | None = None,
        gate_mode: str = "off",
        coverage_ledger: CoverageLedger | None = None,
        confirmation_window: int = 3,
        on_governance: OnGovernanceCallback | None = None,
    ) -> None:
        if seats < 1 or keyword_workers < 1 or job_workers < 1:
            raise ValueError(
                "seats, keyword_workers and job_workers must be at least 1"
            )
        norm_gate_mode = gate_mode.strip().lower()
        if norm_gate_mode not in VALID_GATE_MODES:
            raise ValueError(
                f"invalid gate_mode {gate_mode!r}; expected one of {sorted(VALID_GATE_MODES)}"
            )
        self.transport = transport or OpenCliRunner()
        self.seats = seats
        self.keyword_workers = keyword_workers
        self.job_workers = job_workers
        self._calendar = calendar
        self.on_records = on_records
        self.grant_policy = grant_policy
        self.body_store = body_store
        self.telemetry = telemetry
        self.cache_only = cache_only
        self.epoch_fence = epoch_fence if epoch_fence is not None else EpochFence()
        self.store = Path(store) if store is not None else None
        if isinstance(jobs, dict):
            self._jobs: dict[str, Job] = dict(jobs)
        elif jobs is not None:
            self._jobs = {job.id: job for job in jobs}
        else:
            self._jobs = {}
        self.governance_root = (
            Path(governance_root) if governance_root is not None else None
        )
        self.gate_mode = norm_gate_mode
        self.coverage_ledger = coverage_ledger
        self.confirmation_window = max(1, int(confirmation_window))
        self.on_governance = on_governance
        self._ledger_lock = Lock()
        self._seats = Semaphore(seats)

    def _emit(self, event: str, **fields: Any) -> None:
        if self.telemetry is not None:
            self.telemetry.emit(event, **fields)

    # -- placeholders ----------------------------------------------------

    def last_trading_day(self) -> str:
        """The most recent day the market traded.

        The default has no calendar at all: callers without a price cache
        pass their own calendar function, and a job that needs a trading day
        without one fails loudly instead of guessing.
        """
        if self._calendar is not None:
            return self._calendar()
        raise RuntimeError(
            "no trading calendar configured; "
            "pass calendar=... to Runner or remove {last_trading_day} from the job"
        )

    def render_argv(self, job: Job, keyword: str = "") -> list[str]:
        """Fill the placeholders in a job's argument list.

        {keyword} becomes the word being searched, {today} the current day as
        YYYY-MM-DD, {today8} as YYYYMMDD and {last_trading_day} the last day
        the market traded.
        """
        today = datetime.now().strftime("%Y-%m-%d")
        compact = today.replace("-", "")
        token = "{last_trading_day}"
        trading = (
            self.last_trading_day() if any(token in part for part in job.argv) else ""
        )
        return [
            part.replace("{keyword}", keyword)
            .replace("{today8}", compact)
            .replace("{today}", today)
            .replace(token, trading)
            for part in job.argv
        ]

    # -- running ---------------------------------------------------------

    def _call(self, job: Job, keyword: str) -> KeywordOutcome:
        """Run one keyword and turn its records into rows."""
        argv = list(job.argv)
        body_sha256: str | None = None
        fetch_ms = 0.0
        body_store_ms = 0.0
        parse_ms = 0.0
        try:
            argv = self.render_argv(job, keyword)
            t_fetch = time.perf_counter()
            with self._seats:
                payload = self.transport.payload(argv, job.timeout)
            fetch_ms = round((time.perf_counter() - t_fetch) * 1000.0, 3)

            if self.body_store is not None:
                t_body = time.perf_counter()
                body_sha256 = self.body_store.put_json(payload)
                body_store_ms = round((time.perf_counter() - t_body) * 1000.0, 3)

            records = extract_records(payload, job.records)
        except (ValueError, RuntimeError, subprocess.SubprocessError, OSError) as exc:
            if self.on_records is not None:
                self.on_records(job, keyword, None, argv, exc)
            return KeywordOutcome(
                keyword,
                "failed",
                error=f"{type(exc).__name__}: {exc}",
                body_sha256=body_sha256,
                fetch_ms=fetch_ms,
                body_store_ms=body_store_ms,
            )

        if self.on_records is not None:
            self.on_records(job, keyword, records, argv, None)

        try:
            t_parse = time.perf_counter()
            if not records and job.kind == "market":
                raise MissingMarketData("no market observations")
            fields = FieldMap.of(job.fields)
            rows = build_rows(records, job, scope=keyword, fields=fields)
            if keyword and not job.fields.get("uid"):
                for row in rows:
                    row["uid"] = keyword
            if records and not rows:
                raise ValueError("no usable records")
            parse_ms = round((time.perf_counter() - t_parse) * 1000.0, 3)
        except (ValueError, RuntimeError, subprocess.SubprocessError, OSError) as exc:
            return KeywordOutcome(
                keyword,
                "failed",
                error=f"{type(exc).__name__}: {exc}",
                body_sha256=body_sha256,
                fetch_ms=fetch_ms,
                body_store_ms=body_store_ms,
                parse_ms=parse_ms,
            )
        return KeywordOutcome(
            keyword,
            "success" if rows else "empty",
            rows=rows,
            records=len(records),
            rejected=len(records) - len(rows),
            body_sha256=body_sha256,
            fetch_ms=fetch_ms,
            body_store_ms=body_store_ms,
            parse_ms=parse_ms,
        )

    def _governance_root(self, resolved_store: Path) -> Path:
        if self.governance_root is not None:
            return self.governance_root
        if self.coverage_ledger is not None:
            return self.coverage_ledger.root
        return resolved_store

    def _record_ledger_outcomes(
        self,
        job: Job,
        outcomes: list[KeywordOutcome],
        resolved_store: Path,
        *,
        quarantined_detail: str | None = None,
    ) -> None:
        if (
            self.coverage_ledger is None
            and self.governance_root is None
            and self.gate_mode == "off"
        ):
            return
        gov_root = self._governance_root(resolved_store)

        def _write(ledger: CoverageLedger) -> None:
            for outcome in outcomes:
                unit_key = f"{job.id}:{outcome.keyword}" if outcome.keyword else job.id
                if quarantined_detail is not None:
                    ledger.record_attempt(
                        job.board,
                        unit_key,
                        "error",
                        observed_rows=outcome.row_count,
                        expected_rows=outcome.records or None,
                        source=f"hot-crawler:{job.id}",
                        detail=quarantined_detail,
                        confirmation_window=self.confirmation_window,
                    )
                elif outcome.state == "failed":
                    ledger.record_attempt(
                        job.board,
                        unit_key,
                        "error",
                        observed_rows=0,
                        expected_rows=outcome.records or None,
                        source=f"hot-crawler:{job.id}",
                        detail=outcome.error,
                        confirmation_window=self.confirmation_window,
                    )
                elif outcome.state == "empty":
                    ledger.record_attempt(
                        job.board,
                        unit_key,
                        "empty",
                        observed_rows=0,
                        source=f"hot-crawler:{job.id}",
                        detail="empty_outcome",
                        confirmation_window=self.confirmation_window,
                    )
                elif outcome.rejected > 0:
                    ledger.record_attempt(
                        job.board,
                        unit_key,
                        "partial",
                        observed_rows=outcome.row_count,
                        expected_rows=outcome.records,
                        source=f"hot-crawler:{job.id}",
                        detail=f"rejected={outcome.rejected}",
                        confirmation_window=self.confirmation_window,
                    )
                else:
                    ledger.record_attempt(
                        job.board,
                        unit_key,
                        "ok",
                        observed_rows=outcome.row_count,
                        expected_rows=outcome.records or outcome.row_count,
                        source=f"hot-crawler:{job.id}",
                        confirmation_window=self.confirmation_window,
                    )

        with self._ledger_lock:
            if self.coverage_ledger is not None:
                _write(self.coverage_ledger)
            else:
                with CoverageLedger(gov_root) as ledger:
                    _write(ledger)

    def _evaluate_gate(
        self,
        job: Job,
        rows: list[dict],
        resolved_store: Path,
    ) -> PublicationGateReport | None:
        if self.gate_mode == "off":
            return None
        gov_root = self._governance_root(resolved_store)
        report = evaluate_publication_gate(
            job.board,
            rows,
            lake_root=gov_root,
            mode=self.gate_mode,
        )
        self._emit(
            "governance_gate_evaluated",
            job_id=job.id,
            board=job.board,
            mode=report.mode,
            verdict=report.verdict,
            action=report.action,
            rows_audited=report.rows_audited,
            contradiction_count=report.contradiction_count,
            coverage_only_count=report.coverage_only_count,
            quarantine_dir=report.quarantine_dir,
        )
        return report

    def _commit_projection(
        self,
        job: Job,
        store: Path,
        parquet_path: Path,
        *,
        body_sha256: str | None = None,
        updated_at: str | None = None,
    ) -> dict[str, Any]:
        # If the in-memory fence has not seen this board yet, adopt any persisted epoch.
        if self.epoch_fence.current(job.board) == 0:
            disk_epoch = _read_disk_epoch(parquet_path.parent / META_FILENAME)
            if disk_epoch > 0:
                self.epoch_fence.sync(job.board, disk_epoch)
        expected_epoch = self.epoch_fence.current(job.board)
        transition = ProjectionTransition(
            board=job.board,
            store=store,
            parquet_path=parquet_path,
            rows=None,
            expected_epoch=expected_epoch,
            fence=self.epoch_fence,
            job=job,
            body_sha256=body_sha256,
            listing_mode=job.needs.listing_mode,
            updated_at=updated_at,
            board_dir=parquet_path.parent,
        )
        return transition.commit()

    def run_job(self, job: Job, store: Path | str | None = None) -> JobResult:
        """Run every keyword of one job and persist the usable rows."""
        resolved_store = Path(store) if store is not None else self.store
        if resolved_store is None:
            raise ValueError("store path must be provided")

        grant_ms = 0.0
        if self.grant_policy is not None:
            t_grant = time.perf_counter()
            try:
                check_job_grants(job, self.grant_policy)
            except GrantDeniedError as exc:
                grant_ms = round((time.perf_counter() - t_grant) * 1000.0, 3)
                self._emit(
                    "grant_denied",
                    job_id=job.id,
                    board=job.board,
                    reason=exc.reason,
                    needed=exc.needed,
                    granted=exc.granted,
                    grant_ms=grant_ms,
                )
                raise
            grant_ms = round((time.perf_counter() - t_grant) * 1000.0, 3)
            self._emit(
                "grant_checked",
                job_id=job.id,
                board=job.board,
                allowed=True,
                grant_ms=grant_ms,
            )

        if self.cache_only:
            view = OfflineReadView(resolved_store, self.body_store)
            meta = view.read_board_meta(job.board)
            cached_rows = view.read_latest_jsonl(job.board)
            outcome = KeywordOutcome(
                keyword="",
                state="success" if cached_rows else "empty",
                rows=cached_rows,
                records=len(cached_rows),
                body_sha256=meta.get("body_sha256"),
            )
            self._emit(
                "cache_only_hit",
                job_id=job.id,
                board=job.board,
                rows=len(cached_rows),
                invalidation_epoch=meta.get("invalidation_epoch"),
                grant_ms=grant_ms,
            )
            return JobResult(
                id=job.id,
                board=job.board,
                outcomes=[outcome],
                body_sha256=meta.get("body_sha256"),
                from_cache=True,
            )

        keywords = job.keywords or [""]
        if len(keywords) == 1:
            outcomes = [self._call(job, keywords[0])]
        else:
            with ThreadPoolExecutor(
                max_workers=min(self.keyword_workers, len(keywords))
            ) as pool:
                outcomes = list(
                    pool.map(lambda keyword: self._call(job, keyword), keywords)
                )
        rows = [row for outcome in outcomes for row in outcome.rows]
        body_hashes = [o.body_sha256 for o in outcomes if o.body_sha256]
        job_body_sha256 = body_hashes[-1] if body_hashes else None

        gate_report = self._evaluate_gate(job, rows, resolved_store)
        quarantined = bool(
            gate_report is not None and gate_report.action == "blocked_quarantined"
        )

        store_ms = 0.0
        project_ms = 0.0
        if quarantined:
            if gate_report is not None and gate_report.quarantine_dir:
                qrows_path = Path(gate_report.quarantine_dir) / "quarantined_rows.jsonl"
                qrows_path.write_text(
                    "".join(
                        json.dumps(r, ensure_ascii=False, default=str) + "\n"
                        for r in rows
                    ),
                    encoding="utf-8",
                )
            self._record_ledger_outcomes(
                job,
                outcomes,
                resolved_store,
                quarantined_detail=(
                    f"publication_gate_blocked:{gate_report.quarantine_dir}"
                    if gate_report is not None
                    else "publication_gate_blocked"
                ),
            )
        else:
            t_store = time.perf_counter()
            target = save_rows(rows, job.board, resolved_store)
            store_ms = round((time.perf_counter() - t_store) * 1000.0, 3)

            if rows and target.exists():
                t_proj = time.perf_counter()
                self._commit_projection(
                    job,
                    resolved_store,
                    target,
                    body_sha256=job_body_sha256,
                )
                project_ms = round((time.perf_counter() - t_proj) * 1000.0, 3)
            self._record_ledger_outcomes(job, outcomes, resolved_store)

        result = JobResult(
            id=job.id,
            board=job.board,
            outcomes=outcomes,
            body_sha256=job_body_sha256,
            gate_report=gate_report,
            quarantined=quarantined,
        )
        if self.on_governance is not None:
            self.on_governance(job, result, gate_report)
        self._emit(
            "job_completed",
            job_id=job.id,
            board=job.board,
            status=result.status,
            rows=result.rows,
            body_sha256=job_body_sha256,
            quarantined=quarantined,
            grant_ms=grant_ms,
            fetch_ms=round(sum(o.fetch_ms for o in outcomes), 3),
            body_store_ms=round(sum(o.body_store_ms for o in outcomes), 3),
            parse_ms=round(sum(o.parse_ms for o in outcomes), 3),
            store_ms=store_ms,
            project_ms=project_ms,
        )
        return result

    def replay_from_body_store(
        self,
        job_id: str | Job,
        body_sha256: str,
        *,
        keyword: str = "",
        observed_at: str | None = None,
        store: Path | str | None = None,
        jobs: list[Job] | dict[str, Job] | None = None,
    ) -> JobResult:
        """Deterministically replay a stored raw body without invoking transport."""
        if isinstance(job_id, Job):
            job = job_id
        else:
            registry: dict[str, Job] = dict(self._jobs)
            if isinstance(jobs, dict):
                registry.update(jobs)
            elif jobs is not None:
                for candidate in jobs:
                    registry[candidate.id] = candidate
            if job_id not in registry:
                raise KeyError(f"unknown job id {job_id!r}")
            job = registry[job_id]

        resolved_store = Path(store) if store is not None else self.store
        if resolved_store is None and self.body_store is not None:
            resolved_store = self.body_store.root
        if resolved_store is None:
            raise ValueError("store path must be provided for replay")

        active_body_store = (
            self.body_store
            if self.body_store is not None
            else BodyStore(resolved_store)
        )
        payload = active_body_store.get_json(body_sha256)
        argv = list(job.argv)

        t_parse = time.perf_counter()
        try:
            records = extract_records(payload, job.records)
        except ValueError as exc:
            if self.on_records is not None:
                self.on_records(job, keyword, None, argv, exc)
            outcome = KeywordOutcome(
                keyword,
                "failed",
                error=f"{type(exc).__name__}: {exc}",
                body_sha256=body_sha256,
            )
            return JobResult(
                id=job.id,
                board=job.board,
                outcomes=[outcome],
                body_sha256=body_sha256,
            )

        try:
            if not records and job.kind == "market":
                raise MissingMarketData("no market observations")
            fields = FieldMap.of(job.fields)
            rows = build_rows(records, job, scope=keyword, fields=fields)
            if keyword and not job.fields.get("uid"):
                for row in rows:
                    row["uid"] = keyword
            if records and not rows:
                raise ValueError("no usable records")
            parse_ms = round((time.perf_counter() - t_parse) * 1000.0, 3)
        except (ValueError, RuntimeError, OSError) as exc:
            if self.on_records is not None:
                self.on_records(job, keyword, records, argv, exc)
            outcome = KeywordOutcome(
                keyword,
                "failed",
                error=f"{type(exc).__name__}: {exc}",
                body_sha256=body_sha256,
            )
            return JobResult(
                id=job.id,
                board=job.board,
                outcomes=[outcome],
                body_sha256=body_sha256,
            )

        t_store = time.perf_counter()
        target = save_rows(rows, job.board, resolved_store)
        store_ms = round((time.perf_counter() - t_store) * 1000.0, 3)

        project_ms = 0.0
        if rows and target.exists():
            t_proj = time.perf_counter()
            self._commit_projection(
                job,
                resolved_store,
                target,
                body_sha256=body_sha256,
                updated_at=observed_at,
            )
            project_ms = round((time.perf_counter() - t_proj) * 1000.0, 3)

        if self.on_records is not None:
            self.on_records(job, keyword, records, argv, None)

        outcome = KeywordOutcome(
            keyword=keyword,
            state="success" if rows else "empty",
            rows=rows,
            records=len(records),
            rejected=len(records) - len(rows),
            body_sha256=body_sha256,
            parse_ms=parse_ms,
        )
        result = JobResult(
            id=job.id,
            board=job.board,
            outcomes=[outcome],
            body_sha256=body_sha256,
        )
        self._emit(
            "job_replayed",
            job_id=job.id,
            board=job.board,
            status=result.status,
            rows=result.rows,
            body_sha256=body_sha256,
            parse_ms=parse_ms,
            store_ms=store_ms,
            project_ms=project_ms,
        )
        return result

    def run_jobs(self, jobs: list[Job], store: Path | str | None = None) -> list[JobResult]:
        """Run several jobs, keeping the result order of the input."""
        if not jobs:
            return []
        if len(jobs) == 1:
            return [self.run_job(jobs[0], store)]
        with ThreadPoolExecutor(max_workers=min(self.job_workers, len(jobs))) as pool:
            return list(pool.map(lambda job: self.run_job(job, store), jobs))
