"""Run every check this repository declares, in one command.

The same steps the CI workflow runs, so a developer can prove the tree is
good before pushing. Exits non-zero at the first failure.

Run it with: python tools/verify.py
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

STEPS = [
    (
        "offline test suite",
        [sys.executable, "-m", "pytest", "tests", "-q", "-p", "no:cacheprovider"],
    ),
    ("public boundary scan", [sys.executable, "tools/check_public_boundary.py"]),
    ("add a job example", [sys.executable, "examples/add_a_job.py"]),
    ("benchmark", [sys.executable, "bench/bench_crawler.py"]),
]

# The package ships its own copy of the job definitions; they must match.
SYNC_CHECKS = [
    ("job config in sync", [sys.executable, "tools/sync_job_config.py"]),
]


def run(name: str, command: list[str]) -> bool:
    print(f"\n=== {name} ===", flush=True)
    # The package does not have to be installed: src is enough to run the tests.
    environment = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    result = subprocess.run(command, cwd=ROOT, env=environment, check=False)
    if result.returncode == 0:
        print(f"=== {name}: ok ===", flush=True)
        return True
    print(f"=== {name}: FAILED (exit {result.returncode}) ===", flush=True)
    return False


def main() -> int:
    failed = []
    for name, command in SYNC_CHECKS + STEPS:
        if not run(name, command):
            failed.append(name)
    print()
    if failed:
        print(f"FAILED: {', '.join(failed)}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
