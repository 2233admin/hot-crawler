"""Measure what concurrency buys on the live public endpoints.

The local work is a fraction of a percent of the wall clock, so the only
lever that matters is how many OpenCLI calls are in flight at once. This
script runs the same job set at different seat counts and reports the
measured wall clock for each.

Run it with: python bench/bench_seats.py
"""

from __future__ import annotations

import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from hot_crawler.jobs import load_jobs  # noqa: E402
from hot_crawler.runner import Runner  # noqa: E402
from hot_crawler.transport import OpenCliRunner  # noqa: E402

CONFIG = Path(__file__).resolve().parent.parent / "crawlers.json"
SEATS = (1, 2, 4, 8)
REPEATS = 2


def run_once(jobs, store: Path, seats: int) -> float:
    """Run every job with the given seat count; return the wall clock."""
    runner = Runner(
        transport=OpenCliRunner(), seats=seats, keyword_workers=seats, job_workers=seats
    )
    start = time.perf_counter()
    runner.run_jobs(jobs, store)
    return time.perf_counter() - start


def main() -> int:
    jobs = load_jobs(CONFIG)
    if not jobs:
        print("no jobs configured")
        return 1
    store = Path("data/hot-bench")
    baseline = None
    for seats in SEATS:
        timings = [run_once(jobs, store, seats) for _ in range(REPEATS)]
        median = statistics.median(timings)
        if baseline is None:
            baseline = median
        print(
            f"seats={seats:2}  median {median:7.2f}s"
            f"   min {min(timings):7.2f}s"
            f"   max {max(timings):7.2f}s"
            f"   speedup {baseline / median:5.2f}x"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
