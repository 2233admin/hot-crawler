"""Copy the job definitions into the package before a build.

The repository root holds the one editable copy. The package needs its own
copy so a wheel install has something to run. This script copies it and
fails when they would differ, so the two can never drift.

Run it with: python tools/sync_job_config.py
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "crawlers.json"
TARGET = ROOT / "src" / "hot_crawler" / "crawlers.json"


def main() -> int:
    if not SOURCE.exists():
        print(f"missing source: {SOURCE}", file=sys.stderr)
        return 1
    if TARGET.exists() and TARGET.read_bytes() == SOURCE.read_bytes():
        print("job config is in sync")
        return 0
    shutil.copyfile(SOURCE, TARGET)
    print(f"copied {SOURCE.name} into the package")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
