"""A hot crawler: OpenCLI commands defined in a file, reloaded while it runs.

Every job is one OpenCLI invocation plus a field map that turns its JSON
records into corpus rows. The definitions live in `crawlers.json`; saving that
file reloads them without restarting the process, so a new site, a new keyword
or a changed field map takes effect on the next run. Rows land in a local
Parquet store that keeps one copy per document.

OpenCLI already carries the site adapters with their own login and anti-bot
handling, so this package never needs to know how a site works.
"""

from .jobs import Job, JobConfigError, load_job_layers, load_jobs, write_jobs
from .projection import (
    META_FILENAME,
    SCHEMA_VERSION,
    list_projected_boards,
    project_board_meta,
    write_board_meta,
)
from .runner import JobResult, Runner
from .store import load_rows, save_rows
from .transport import OpenCliRunner

__all__ = [
    "Job",
    "JobConfigError",
    "JobResult",
    "META_FILENAME",
    "OpenCliRunner",
    "Runner",
    "SCHEMA_VERSION",
    "list_projected_boards",
    "load_job_layers",
    "load_jobs",
    "load_rows",
    "project_board_meta",
    "save_rows",
    "write_board_meta",
    "write_jobs",
]
