"""Measure the crawler on work it can do without the network.

The benchmark replays recorded payloads through the real runner and store, so
it measures mapping, merging and publishing — the parts this package owns —
instead of waiting on a remote site.

Run it with: python bench/bench_crawler.py
"""

from __future__ import annotations

import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from hot_crawler.jobs import Job  # noqa: E402
from hot_crawler.runner import Runner  # noqa: E402

RECORDS_PER_JOB = 500
KEYWORDS = 16
REPEATS = 5


class ReplayTransport:
    """Replays one recorded payload for every keyword."""

    def __init__(self, records: list[dict]) -> None:
        self.records = records
        self.calls = 0

    def payload(self, argv: list[str], timeout: float | None = None):
        self.calls += 1
        return {"ok": True, "data": self.records}


def make_records(count: int) -> list[dict]:
    return [
        {
            "title": f"市场消息 {index}",
            "summary": f"正文 {index}",
            "time": "2026-11-29 19:50:30",
            "code": f"code{index}",
        }
        for index in range(count)
    ]


def bench_mapping(records: list[dict], repeats: int = REPEATS) -> list[float]:
    from hot_crawler.records import build_rows

    job = Job(
        id="wire",
        argv=["eastmoney", "kuaixun"],
        board="cn-bench",
        fields={"title": "title", "text": "summary", "date": "time", "uid": "code"},
        key="title",
        date="source",
    )
    timings = []
    for _ in range(repeats):
        start = time.perf_counter()
        build_rows(records, job)
        timings.append(time.perf_counter() - start)
    return timings


def bench_publish(records: list[dict], repeats: int = REPEATS) -> list[float]:
    job = Job(
        id="wire",
        argv=["eastmoney", "kuaixun"],
        board="cn-bench",
        fields={"title": "title", "text": "summary", "date": "time", "uid": "code"},
        key="title",
        date="source",
    )
    timings = []
    with tempfile.TemporaryDirectory() as directory:
        store = Path(directory)
        runner = Runner(transport=ReplayTransport(records), seats=4, keyword_workers=4)
        for _ in range(repeats):
            start = time.perf_counter()
            runner.run_job(job, store)
            timings.append(time.perf_counter() - start)
    return timings


def bench_keywords(records: list[dict], repeats: int = REPEATS) -> list[float]:
    job = Job(
        id="wire",
        argv=["eastmoney", "kuaixun", "{keyword}"],
        board="cn-bench",
        fields={"title": "title", "text": "summary", "date": "time"},
        key="title",
        date="source",
        keywords=[f"关键词{index}" for index in range(KEYWORDS)],
    )
    timings = []
    with tempfile.TemporaryDirectory() as directory:
        store = Path(directory)
        for workers in (1, 4, 8):
            runner = Runner(
                transport=ReplayTransport(records),
                seats=workers,
                keyword_workers=workers,
            )
            start = time.perf_counter()
            runner.run_job(job, store)
            timings.append(time.perf_counter() - start)
    return timings


def report(name: str, timings: list[float], unit: str = "ms") -> None:
    median = statistics.median(timings) * 1000
    fastest = min(timings) * 1000
    slowest = max(timings) * 1000
    print(
        f"{name:24} median {median:8.2f}{unit}   min {fastest:8.2f}{unit}   max {slowest:8.2f}{unit}"
    )


def main() -> int:
    records = make_records(RECORDS_PER_JOB)
    print(
        f"records per job: {RECORDS_PER_JOB}, keywords: {KEYWORDS}, repeats: {REPEATS}"
    )
    print("\n-- local work only, no network --")
    report("map records", bench_mapping(records))
    report("map + publish", bench_publish(records))
    serial = bench_keywords(records)[0]
    concurrent = bench_keywords(records)[1]
    print(f"{'keywords serial':24} {serial * 1000:8.2f}ms")
    print(f"{'keywords concurrent':24} {concurrent * 1000:8.2f}ms")
    if concurrent:
        print(f"{'replay speedup':24} {serial / concurrent:8.2f}x")
    # Replaying a payload has no wait in it, so threads only add overhead here.
    # The concurrency payoff shows up against live endpoints: bench/bench_seats.py.
    print(
        "\nThe replay numbers contain no network wait, so keyword concurrency cannot\n"
        "pay for itself here. Measure the real thing with bench/bench_seats.py."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
