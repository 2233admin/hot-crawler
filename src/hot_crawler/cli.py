"""Command line entry point.

Subcommands are separate verbs instead of a pile of flags: list, run, run-all,
replay, boards, rows, dashboard, write-config. Every command prints either a
readable table or JSON (`--json`), and the exit code says whether the run
succeeded.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import datasets
from .body_store import BodyCorruptError, BodyStore, OfflineMissError
from .dashboard import Dashboard, serve
from .jobs import Job, JobConfigError, load_jobs, write_jobs
from .projection import (
    OfflineReadView,
    ProjectionCorruptError,
    list_projected_boards,
)
from .render import (
    render_boards,
    render_jobs,
    render_json,
    render_projected_boards,
    render_results,
    render_rows,
)
from .runner import Runner
from .store import board_summary, load_rows, save_rows
from .telemetry import JsonlTelemetrySink
from .transport import OpenCliRunner

ROOT = Path(__file__).resolve().parent.parent.parent
# The packaged job file ships with the wheel so a fresh install has something
# to run. A crawlers.json in the working directory wins over it, so a user
# edits their own copy instead of the installed one.
PACKAGED_CONFIG = Path(__file__).resolve().parent / "crawlers.json"
DEFAULT_CONFIG = Path.cwd() / "crawlers.json"
if not DEFAULT_CONFIG.exists():
    DEFAULT_CONFIG = PACKAGED_CONFIG
DEFAULT_STORE = Path.cwd() / "data" / "hot"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="hot-crawler", description=__doc__)
    parser.add_argument(
        "--config", type=Path, default=DEFAULT_CONFIG, help="job definitions file"
    )
    parser.add_argument(
        "--store", type=Path, default=DEFAULT_STORE, help="row store directory"
    )
    parser.add_argument(
        "--json", action="store_true", help="print JSON instead of a table"
    )
    parser.add_argument(
        "--seats", type=int, default=4, help="maximum concurrent opencli calls"
    )
    parser.add_argument(
        "--keyword-workers", type=int, default=4, help="concurrent keywords per job"
    )
    parser.add_argument("--job-workers", type=int, default=1, help="concurrent jobs")
    parser.add_argument(
        "--opencli",
        default="",
        help="path to the opencli executable (default: found on PATH)",
    )
    parser.add_argument(
        "--telemetry-jsonl",
        type=Path,
        default=None,
        help="optional path to append structured JSONL telemetry events",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add(name: str, help_text: str):
        """Add a subcommand that also accepts the global flags."""
        sub = subparsers.add_parser(name, help=help_text)
        # The same flags work before or after the command name.
        sub.add_argument("--config", type=Path, default=argparse.SUPPRESS)
        sub.add_argument("--store", type=Path, default=argparse.SUPPRESS)
        sub.add_argument("--json", action="store_true", default=argparse.SUPPRESS)
        sub.add_argument("--seats", type=int, default=argparse.SUPPRESS)
        sub.add_argument("--keyword-workers", type=int, default=argparse.SUPPRESS)
        sub.add_argument("--job-workers", type=int, default=argparse.SUPPRESS)
        sub.add_argument("--opencli", default=argparse.SUPPRESS)
        sub.add_argument("--telemetry-jsonl", type=Path, default=argparse.SUPPRESS)
        return sub

    add("list", "show the configured jobs")

    run = add("run", "run one job")
    run.add_argument("job", help="job id")

    run_all = add("run-all", "run every job")
    run_all.add_argument(
        "--market", default="", choices=["", "china", "global", "unscoped"]
    )

    replay = add("replay", "replay one stored raw body without network access")
    replay.add_argument("job_id", help="job id")
    replay.add_argument("body_sha256", help="SHA-256 hex digest in the body store")
    replay.add_argument("--keyword", default="", help="optional keyword scope")
    replay.add_argument(
        "--observed-at",
        default=None,
        help="optional UTC ISO timestamp for projection metadata",
    )

    boards = add("boards", "show what the store holds")
    boards.add_argument("--limit", type=int, default=50)
    boards.add_argument(
        "--projected",
        action="store_true",
        help="read projected meta.json board descriptors strictly read-only",
    )
    boards.add_argument(
        "--cache-only",
        action="store_true",
        help="read projected boards strictly read-only via OfflineReadView",
    )

    rows = add("rows", "show the latest stored rows")
    rows.add_argument("--board", default="")
    rows.add_argument("--limit", type=int, default=20)

    dashboard = add("dashboard", "serve the read-only local dashboard")
    dashboard.add_argument("--port", type=int, default=8787)

    write = add("write-config", "rewrite the job file from a normalized load")
    write.add_argument("--dry-run", action="store_true")
    tokens = add("fetch-tokens", "fetch OpenRouter daily token rankings by vendor")
    tokens.add_argument("--days", type=int, default=30)
    tokens.add_argument("--start", default="")
    tokens.add_argument("--end", default="")

    add("fetch-prices", "fetch LLM price history snapshots")
    return parser


def _runner(
    arguments,
    *,
    jobs: list[Job] | None = None,
    with_body_store: bool = False,
) -> Runner:
    telemetry = (
        JsonlTelemetrySink(arguments.telemetry_jsonl)
        if arguments.telemetry_jsonl is not None
        else None
    )
    body_store = BodyStore(arguments.store) if with_body_store else None
    return Runner(
        transport=OpenCliRunner(command=arguments.opencli or None),
        seats=arguments.seats,
        keyword_workers=arguments.keyword_workers,
        job_workers=arguments.job_workers,
        body_store=body_store,
        telemetry=telemetry,
        store=arguments.store,
        jobs=jobs,
    )


def _print_jobs(jobs: list[Job], as_json: bool) -> None:
    payload = [
        {
            "id": job.id,
            "board": job.board,
            "market": job.market,
            "kind": job.kind,
            "argv": job.argv,
            "keywords": job.keywords,
            "date": job.date,
            "timezone": job.timezone,
        }
        for job in jobs
    ]
    print(render_json(payload) if as_json else render_jobs(payload))


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        jobs = load_jobs(arguments.config)
    except (JobConfigError, json.JSONDecodeError) as exc:
        print(f"配置错误 {arguments.config}: {exc}", file=sys.stderr)
        return 2

    if arguments.command == "list":
        _print_jobs(jobs, arguments.json)
        return 0

    if arguments.command == "write-config":
        if arguments.dry_run:
            print(f"would write {len(jobs)} jobs to {arguments.config}")
            return 0
        write_jobs(jobs, arguments.config)
        print(f"wrote {len(jobs)} jobs to {arguments.config}")
        return 0

    if arguments.command == "boards":
        if arguments.cache_only:
            try:
                projected = OfflineReadView(arguments.store).list_boards()[
                    : arguments.limit
                ]
            except ProjectionCorruptError as exc:
                print(f"projection corrupt: {exc}", file=sys.stderr)
                return 2
            print(
                render_json(projected)
                if arguments.json
                else render_projected_boards(projected)
            )
            return 0
        if arguments.projected:
            try:
                projected = list_projected_boards(arguments.store)[: arguments.limit]
            except ProjectionCorruptError as exc:
                print(f"projection corrupt: {exc}", file=sys.stderr)
                return 2
            print(
                render_json(projected)
                if arguments.json
                else render_projected_boards(projected)
            )
            return 0
        summary = board_summary(arguments.store)[: arguments.limit]
        print(render_json(summary) if arguments.json else render_boards(summary))
        return 0

    if arguments.command == "rows":
        stored = load_rows(arguments.board, arguments.store)[-arguments.limit :]
        print(
            render_json(stored)
            if arguments.json
            else render_rows(stored, arguments.limit)
        )
        return 0

    if arguments.command == "dashboard":
        serve(Dashboard(arguments.config, arguments.store), port=arguments.port)
        return 0

    if arguments.command == "fetch-tokens":
        try:
            payload = datasets.fetch_rankings(
                arguments.start or None,
                arguments.end or None,
                days=arguments.days,
            )
            rows = datasets.token_rows(payload)
            save_rows(rows, datasets.TOKEN_BOARD, arguments.store)
        except (datasets.MissingApiKey, ValueError, OSError) as exc:
            print(f"fetch-tokens failed: {exc}", file=sys.stderr)
            return 2
        summary = {"board": datasets.TOKEN_BOARD, "rows": len(rows)}
        print(
            render_json(summary)
            if arguments.json
            else f"wrote {len(rows)} vendor-day rows to {datasets.TOKEN_BOARD}"
        )
        return 0

    if arguments.command == "fetch-prices":
        try:
            rows = datasets.price_rows(datasets.fetch_price_history())
            save_rows(rows, datasets.PRICE_BOARD, arguments.store)
        except (ValueError, OSError) as exc:
            print(f"fetch-prices failed: {exc}", file=sys.stderr)
            return 2
        summary = {"board": datasets.PRICE_BOARD, "rows": len(rows)}
        print(
            render_json(summary)
            if arguments.json
            else f"wrote {len(rows)} price rows to {datasets.PRICE_BOARD}"
        )
        return 0

    if arguments.command == "replay":
        job = next(
            (candidate for candidate in jobs if candidate.id == arguments.job_id), None
        )
        if job is None:
            print(f"未知作业 {arguments.job_id}", file=sys.stderr)
            return 2
        try:
            result = _runner(
                arguments, jobs=jobs, with_body_store=True
            ).replay_from_body_store(
                job.id,
                arguments.body_sha256,
                keyword=arguments.keyword,
                observed_at=arguments.observed_at,
                store=arguments.store,
            )
        except (OfflineMissError, BodyCorruptError, KeyError, ValueError) as exc:
            print(f"replay failed: {exc}", file=sys.stderr)
            return 2
        results = [result.as_dict()]
        print(render_json(results) if arguments.json else render_results(results))
        return int(result.status == "failed")

    if arguments.command == "run":
        job = next(
            (candidate for candidate in jobs if candidate.id == arguments.job), None
        )
        if job is None:
            print(f"未知作业 {arguments.job}", file=sys.stderr)
            return 2
        results = [
            _runner(arguments, jobs=jobs, with_body_store=True)
            .run_job(job, arguments.store)
            .as_dict()
        ]
    else:
        selected = jobs
        if arguments.market:
            selected = [job for job in jobs if job.market == arguments.market]
        results = [
            result.as_dict()
            for result in _runner(
                arguments, jobs=jobs, with_body_store=True
            ).run_jobs(selected, arguments.store)
        ]

    print(render_json(results) if arguments.json else render_results(results))
    if not results:
        return 1
    return int(all(result["status"] == "failed" for result in results))


if __name__ == "__main__":
    raise SystemExit(main())
