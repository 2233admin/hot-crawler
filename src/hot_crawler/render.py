"""Human-readable rendering for the command line.

The JSON output stays the machine contract; this module is the screen
version of it. Nothing here changes what the crawler does.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import datetime

STATUS_MARK = {
    "success": "ok",
    "empty": "--",
    "partial": "~~",
    "failed": "!!",
}


def terminal_width(default: int = 100) -> int:
    return shutil.get_terminal_size((default, 20)).columns


def _fit(text: str, width: int) -> str:
    """Shorten text to width, marking the cut with an ellipsis."""
    if width <= 1:
        return ""
    if len(text) <= width:
        return text
    return text[: width - 1] + "…"


def render_table(headers: list[str], rows: list[list[str]], gap: str = "  ") -> str:
    """Render rows as an aligned table, sized to the terminal."""
    widths = [len(header) for header in headers]
    for row in rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(cell))
    lines = [gap.join(header.ljust(widths[index]) for index, header in enumerate(headers)).rstrip()]
    for row in rows:
        lines.append(gap.join(cell.ljust(widths[index]) for index, cell in enumerate(row)).rstrip())
    return "\n".join(lines)


def render_jobs(jobs: list[dict]) -> str:
    """The job list: what will run, against which board."""
    headers = ["JOB", "BOARD", "MARKET", "KIND", "KEYWORDS", "COMMAND"]
    rows = []
    for job in jobs:
        keywords = job.get("keywords") or []
        rows.append(
            [
                job["id"],
                job["board"],
                job.get("market", "unscoped"),
                job.get("kind", "snapshot"),
                str(len(keywords)) if keywords else "-",
                " ".join(job.get("argv", [])),
            ]
        )
    if not rows:
        return "no jobs configured"
    return render_table(headers, rows)


def render_results(results: list[dict]) -> str:
    """The outcome of a run: one line per job, with the failures spelled out."""
    headers = ["STATUS", "JOB", "BOARD", "ROWS", "DETAIL"]
    rows = []
    for result in results:
        detail = ""
        errors = result.get("errors") or {}
        if errors:
            first = next(iter(errors.items()))
            detail = f"{first[0]}: {first[1]}"
            if len(errors) > 1:
                detail += f" (+{len(errors) - 1} more)"
        elif result.get("rejected"):
            detail = "rejected " + ", ".join(
                f"{keyword}={count}" for keyword, count in result["rejected"].items()
            )
        elif result.get("status_per_keyword"):
            states: dict[str, int] = {}
            for state in result["status_per_keyword"].values():
                states[state] = states.get(state, 0) + 1
            detail = " ".join(f"{count} {state}" for state, count in sorted(states.items()))
        rows.append(
            [
                STATUS_MARK.get(result.get("status", ""), "??"),
                result.get("id", ""),
                result.get("board", ""),
                str(result.get("rows", 0)),
                _fit(detail, 60),
            ]
        )
    if not rows:
        return "no jobs ran"
    return render_table(headers, rows)


def render_boards(summary: list[dict]) -> str:
    """The board summary: how many documents each board holds."""
    headers = ["BOARD", "DOCUMENTS", "LATEST"]
    rows = [[item["board"], str(item["documents"]), item["latest"] or "-"] for item in summary]
    if not rows:
        return "the store is empty"
    return render_table(headers, rows)


def render_projected_boards(projected: list[dict]) -> str:
    """Projected read-only board metadata summary."""
    headers = ["BOARD", "JOB", "ROWS", "INFERRED", "LATEST", "UPDATED"]
    rows = [
        [
            str(item.get("board") or ""),
            str(item.get("job_id") or "-"),
            str(item.get("row_count", 0)),
            str(item.get("inferred_timestamp_rows", 0)),
            str(item.get("latest_created_at") or "-"),
            str(item.get("updated_at") or "-"),
        ]
        for item in projected
    ]
    if not rows:
        return "no projected boards"
    return render_table(headers, rows)


def render_rows(rows: list[dict], limit: int = 20) -> str:
    """The most recent rows of one board."""
    headers = ["CREATED", "BOARD", "TITLE", "URL"]
    table = []
    for row in rows[-limit:]:
        table.append(
            [
                row.get("created_at") or "-",
                row.get("board", ""),
                _fit(row.get("title") or "", 48),
                _fit(row.get("url") or "", 48),
            ]
        )
    if not table:
        return "no rows stored"
    return render_table(headers, table)


def render_json(payload) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2, default=str)


def relative_time(stamp: str) -> str:
    """How long ago a timestamp was, in words."""
    if not stamp:
        return "-"
    try:
        moment = datetime.strptime(stamp[:16], "%Y-%m-%d %H:%M")
    except ValueError:
        return stamp
    seconds = (datetime.now() - moment).total_seconds()
    if seconds < 60:
        return "just now"
    if seconds < 3600:
        return f"{int(seconds // 60)}m ago"
    if seconds < 86400:
        return f"{int(seconds // 3600)}h ago"
    return f"{int(seconds // 86400)}d ago"


def supports_color() -> bool:
    return os.environ.get("NO_COLOR") is None and os.environ.get("TERM") != "dumb"
