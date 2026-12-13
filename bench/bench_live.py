"""Measure where the wall-clock time actually goes.

The mapping and publishing work is a few milliseconds per job. The rest is
waiting for OpenCLI to answer. This script measures both against the live
public endpoints so the split is measured, not assumed.

Run it with: python bench/bench_live.py
"""

from __future__ import annotations

import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from hot_crawler.jobs import load_jobs  # noqa: E402
from hot_crawler.records import build_rows  # noqa: E402
from hot_crawler.runner import Runner  # noqa: E402
from hot_crawler.transport import OpenCliRunner  # noqa: E402

CONFIG = Path(__file__).resolve().parent.parent / "crawlers.json"
REPEATS = 3


def measure_live(jobs, store: Path) -> tuple[list[float], list[float]]:
    """Return (network seconds, local seconds) for one pass over the jobs."""
    transport = OpenCliRunner()
    runner = Runner(transport=transport, seats=4, keyword_workers=8)
    network: list[float] = []
    local: list[float] = []
    for job in jobs:
        start = time.perf_counter()
        try:
            payload = transport.payload(runner.render_argv(job), job.timeout)
        except Exception:
            continue
        network.append(time.perf_counter() - start)
        records = payload.get("data") if isinstance(payload, dict) else payload
        if not isinstance(records, list):
            continue
        local_start = time.perf_counter()
        build_rows(records, job)
        local.append(time.perf_counter() - local_start)
    return network, local


def report(name: str, timings: list[float]) -> None:
    if not timings:
        print(f"{name:28} no samples")
        return
    print(
        f"{name:28} median {statistics.median(timings) * 1000:9.1f}ms"
        f"   min {min(timings) * 1000:9.1f}ms"
        f"   max {max(timings) * 1000:9.1f}ms"
        f"   n={len(timings)}"
    )


def main() -> int:
    jobs = load_jobs(CONFIG)
    if not jobs:
        print("no jobs configured")
        return 1
    network_all: list[float] = []
    local_all: list[float] = []
    for _ in range(REPEATS):
        network, local = measure_live(jobs, Path("data/hot"))
        network_all.extend(network)
        local_all.extend(local)
    report("opencli call (network)", network_all)
    report("mapping (local)", local_all)
    if network_all and local_all:
        network_total = sum(network_all)
        local_total = sum(local_all)
        print()
        print(
            f"network share: {network_total / (network_total + local_total) * 100:.1f}%"
        )
        print(
            f"local share:   {local_total / (network_total + local_total) * 100:.1f}%"
        )
        print(
            f"a 100x faster mapping would save "
            f"{local_total / 100 * 1000:.1f}ms of {network_total * 1000:.1f}ms network wait "
            f"({local_total / network_total * 100:.2f}% of the wall clock)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
