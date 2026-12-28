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
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from threading import Semaphore

from .jobs import Job
from .payload import extract_records
from .projection import write_board_meta
from .records import FieldMap, build_rows
from .store import save_rows
from .transport import OpenCliRunner

KeywordState = str  # "success" | "empty" | "failed"
OnRecordsCallback = Callable[
    [Job, str, list[dict] | None, list[str], Exception | None], None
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
        if len(self.outcomes) > 1 or self.outcomes[0].keyword:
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
        return payload


class Runner:
    """Runs jobs with an explicit seat limit and an explicit transport."""

    def __init__(
        self,
        transport: OpenCliRunner | None = None,
        seats: int = 4,
        keyword_workers: int = 4,
        job_workers: int = 1,
        calendar: Callable[[], str] | None = None,
        on_records: OnRecordsCallback | None = None,
    ) -> None:
        if seats < 1 or keyword_workers < 1 or job_workers < 1:
            raise ValueError(
                "seats, keyword_workers and job_workers must be at least 1"
            )
        self.transport = transport or OpenCliRunner()
        self.seats = seats
        self.keyword_workers = keyword_workers
        self.job_workers = job_workers
        self._calendar = calendar
        self.on_records = on_records
        self._seats = Semaphore(seats)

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
        try:
            argv = self.render_argv(job, keyword)
            with self._seats:
                payload = self.transport.payload(argv, job.timeout)
            records = extract_records(payload, job.records)
        except (ValueError, RuntimeError, subprocess.SubprocessError, OSError) as exc:
            if self.on_records is not None:
                self.on_records(job, keyword, None, argv, exc)
            return KeywordOutcome(
                keyword, "failed", error=f"{type(exc).__name__}: {exc}"
            )

        if self.on_records is not None:
            self.on_records(job, keyword, records, argv, None)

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
        except (ValueError, RuntimeError, subprocess.SubprocessError, OSError) as exc:
            return KeywordOutcome(
                keyword, "failed", error=f"{type(exc).__name__}: {exc}"
            )
        return KeywordOutcome(
            keyword,
            "success" if rows else "empty",
            rows=rows,
            records=len(records),
            rejected=len(records) - len(rows),
        )

    def run_job(self, job: Job, store: Path) -> JobResult:
        """Run every keyword of one job and persist the usable rows."""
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
        target = save_rows(rows, job.board, store)
        if rows and target.exists():
            write_board_meta(target.parent, job=job)
        return JobResult(id=job.id, board=job.board, outcomes=outcomes)

    def run_jobs(self, jobs: list[Job], store: Path) -> list[JobResult]:
        """Run several jobs, keeping the result order of the input."""
        if not jobs:
            return []
        if len(jobs) == 1:
            return [self.run_job(jobs[0], store)]
        with ThreadPoolExecutor(max_workers=min(self.job_workers, len(jobs))) as pool:
            return list(pool.map(lambda job: self.run_job(job, store), jobs))
