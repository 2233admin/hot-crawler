"""Add a job to the configuration and run it, end to end.

This is the path the README promises: edit crawlers.json, run the job, read
the rows back. It uses a local file as the "site" so the check needs no
network and no OpenCLI install: a fake opencli script stands in for the real
one and prints the payload the job expects.

Run it with: python examples/add_a_job.py
"""

from __future__ import annotations

import json
import os
import stat
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from hot_crawler.cli import main  # noqa: E402
from hot_crawler.store import load_rows  # noqa: E402

SITE = """
{
  "ok": true,
  "data": [
    {"title": "第一条示例快讯", "summary": "正文", "time": "2026-12-13 09:00:00", "code": "x1"},
    {"title": "第二条示例快讯", "summary": "正文", "time": "2026-12-13 09:05:00", "code": "x2"}
  ]
}
"""

FAKE_OPENCLI_WINDOWS = """@echo off
rem A stand-in for the opencli executable: prints the recorded payload.
type "%OPENCLI_FAKE_PAYLOAD%"
"""

FAKE_OPENCLI_POSIX = """#!/bin/sh
# A stand-in for the opencli executable: prints the recorded payload.
cat "$OPENCLI_FAKE_PAYLOAD"
"""


def main_entry() -> int:
    with tempfile.TemporaryDirectory() as directory:
        workspace = Path(directory)
        site = workspace / "site.json"
        site.write_text(SITE, encoding="utf-8")

        fake = workspace / ("opencli.cmd" if os.name == "nt" else "opencli")
        fake.write_text(
            FAKE_OPENCLI_WINDOWS if os.name == "nt" else FAKE_OPENCLI_POSIX,
            encoding="utf-8",
        )
        fake.chmod(fake.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)

        config = workspace / "crawlers.json"
        config.write_text(
            json.dumps(
                {
                    "jobs": [
                        {
                            "id": "my-site",
                            "argv": ["mysite", "news", "--limit", "10"],
                            "board": "cn-my-site",
                            "fields": {
                                "title": "title",
                                "text": "summary",
                                "date": "time",
                                "uid": "code",
                            },
                            "key": "code",
                            "date": "source",
                            "market": "unscoped",
                        }
                    ]
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        store = workspace / "store"
        os.environ["OPENCLI_FAKE_PAYLOAD"] = str(site)

        print("== list ==")
        main(["--config", str(config), "--store", str(store), "list"])

        print("\n== run ==")
        code = main(
            [
                "--config",
                str(config),
                "--store",
                str(store),
                "--opencli",
                str(fake),
                "run",
                "my-site",
            ]
        )
        print(f"exit code: {code}")

        print("\n== rows ==")
        main(["--config", str(config), "--store", str(store), "rows", "--limit", "10"])

        rows = load_rows("cn-my-site", store)
        print(f"\nstored rows: {len(rows)}")
        for row in rows:
            print(f"  {row['created_at']}  {row['title']}  uid={row['uid']}")
        if len(rows) != 2:
            print("FAILED: expected two rows")
            return 1
        print("\nOK: a new job in the configuration runs and lands in the store")
        return 0


if __name__ == "__main__":
    raise SystemExit(main_entry())
