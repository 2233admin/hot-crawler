"""A read-only local dashboard.

The service only reads: it lists the jobs, summarizes the boards and shows
the latest rows. It never starts a crawl. A browser page on the same machine
could not make the crawler fetch anything through it, so it can be exposed on
the loopback interface without a login.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from .body_store import OfflineMissError
from .jobs import Job, load_jobs
from .projection import (
    OfflineReadView,
    ProjectionCorruptError,
    list_projected_boards,
)
from .render import relative_time, render_boards, render_jobs, render_rows
from .store import board_summary, load_rows

PAGE = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>热爬虫 · 只读看板</title>
<style>
  :root { color-scheme: light dark; --fg: #16181d; --muted: #6b7280; --border: #e5e7eb;
          --surface: #ffffff; --accent: #2563eb; --ok: #15803d; --warn: #b45309; --bad: #b91c1c; }
  @media (prefers-color-scheme: dark) {
    :root { --fg: #e8eaed; --muted: #9aa3af; --border: #2b2f36; --surface: #14171c; --accent: #7aa2f7; }
  }
  * { box-sizing: border-box; }
  body { margin: 0; padding: 32px 24px 64px; color: var(--fg); background: var(--surface);
         font: 15px/1.6 -apple-system, "Segoe UI", "Noto Sans SC", system-ui, sans-serif; }
  main { max-width: 1080px; margin: 0 auto; }
  h1 { font-size: 22px; margin: 0 0 4px; letter-spacing: -0.01em; }
  .sub { color: var(--muted); font-size: 13px; margin-bottom: 28px; }
  section { margin-bottom: 36px; }
  h2 { font-size: 13px; text-transform: uppercase; letter-spacing: 0.08em; color: var(--muted);
       font-weight: 600; margin: 0 0 12px; }
  table { width: 100%; border-collapse: collapse; font-size: 14px; }
  th, td { text-align: left; padding: 9px 12px; border-bottom: 1px solid var(--border);
           vertical-align: top; }
  th { font-size: 12px; color: var(--muted); font-weight: 600; text-transform: uppercase;
       letter-spacing: 0.04em; }
  tbody tr:last-child td { border-bottom: none; }
  td.num { text-align: right; font-variant-numeric: tabular-nums; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 13px; }
  a { color: var(--accent); text-decoration: none; }
  a:hover { text-decoration: underline; }
  .empty { color: var(--muted); padding: 12px 0; }
</style>
</head>
<body>
<main>
  <h1>热爬虫 · 只读看板</h1>
  <p class="sub">本地只读视图。这个页面不会触发抓取。</p>
  <section><h2>板汇总</h2><div id="boards"></div></section>
  <section><h2>作业</h2><div id="jobs"></div></section>
  <section><h2>最近记录</h2><div id="rows"></div></section>
</main>
<script>
const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({'&':'&','<':'<','>':'>','"':'"'}[c]));
const table = (head, rows) => rows.length
  ? '<table><thead><tr>' + head.map((h) => `<th>${esc(h)}</th>`).join('') + '</tr></thead><tbody>'
    + rows.map((r) => '<tr>' + r.map((c) => `<td>${c}</td>`).join('') + '</tr>').join('')
    + '</tbody></table>'
  : '<p class="empty">暂无数据</p>';
fetch('/api/boards').then((r) => r.json()).then((d) => {
  document.getElementById('boards').innerHTML = table(['板', '文档数', '最新记录'], d.boards.map((b) =>
    [esc(b.board), `<span class="num">${b.documents}</span>`, esc(b.latest || '-')]));
});
fetch('/api/jobs').then((r) => r.json()).then((d) => {
  document.getElementById('jobs').innerHTML = table(['作业', '板', '市场', '类型', '命令'], d.jobs.map((j) =>
    [esc(j.id), esc(j.board), esc(j.market), esc(j.kind), `<span class="mono">${esc(j.argv.join(' '))}</span>`]));
});
fetch('/api/rows?limit=30').then((r) => r.json()).then((d) => {
  document.getElementById('rows').innerHTML = table(['时间', '板', '标题'], d.rows.map((r) =>
    [esc(r.created_at || '-'), esc(r.board), esc(r.title || '')]));
});
</script>
</body>
</html>
"""


class Dashboard:
    """The read-only view over a job file and a row store."""

    def __init__(self, config: Path, store: Path) -> None:
        self.config = config
        self.store = store

    def jobs(self) -> list[Job]:
        return load_jobs(self.config)

    def boards(self) -> list[dict]:
        return board_summary(self.store)

    def projected_boards(self) -> list[dict]:
        return list_projected_boards(self.store)

    def offline_view(self) -> OfflineReadView:
        return OfflineReadView(self.store)

    def projected_latest(self, board: str, limit: int | None = None) -> list[dict]:
        return self.offline_view().read_latest_jsonl(board, limit=limit)

    def projected_dates(self, board: str) -> dict:
        return self.offline_view().read_by_date(board)

    def rows(self, board: str = "", limit: int = 30) -> list[dict]:
        return load_rows(board, self.store)[-limit:]

    def job_payload(self) -> dict:
        return {
            "jobs": [
                {
                    "id": job.id,
                    "board": job.board,
                    "market": job.market,
                    "kind": job.kind,
                    "argv": job.argv,
                    "keywords": job.keywords,
                }
                for job in self.jobs()
            ]
        }


def make_handler(dashboard: Dashboard):
    """Build the read-only HTTP handler bound to a dashboard."""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # keep the console quiet
            return

        def _send(self, body: bytes, content_type: str, status: int = 200) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _json(self, payload: dict, status: int = 200) -> None:
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            self._send(body, "application/json; charset=utf-8", status)

        def do_GET(self) -> None:  # noqa: N802 - http.server naming
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            if parsed.path in ("/", "/index.html"):
                self._send(PAGE.encode("utf-8"), "text/html; charset=utf-8")
                return
            if parsed.path == "/api/jobs":
                self._json(dashboard.job_payload())
                return
            if parsed.path == "/api/boards":
                self._json({"boards": dashboard.boards()})
                return
            if parsed.path == "/api/projected":
                try:
                    self._json({"boards": dashboard.projected_boards()})
                except ProjectionCorruptError as exc:
                    self._json({"error": str(exc)}, status=500)
                return
            if parsed.path.startswith("/api/projected/"):
                suffix = parsed.path[len("/api/projected/") :]
                parts = suffix.split("/")
                if len(parts) == 2 and parts[0] and parts[1] in {"latest", "dates"}:
                    board = unquote(parts[0])
                    action = parts[1]
                    try:
                        if action == "latest":
                            raw_limit = (query.get("limit") or [None])[0]
                            limit = int(raw_limit) if raw_limit is not None else None
                            rows = dashboard.projected_latest(board, limit=limit)
                            self._json({"board": board, "rows": rows})
                            return
                        dates = dashboard.projected_dates(board)
                        self._json(dates)
                        return
                    except ValueError as exc:
                        if isinstance(exc, ProjectionCorruptError):
                            self._json({"error": str(exc)}, status=500)
                        else:
                            self._json({"error": f"invalid query: {exc}"}, status=400)
                        return
                    except OfflineMissError as exc:
                        self._json({"error": str(exc)}, status=404)
                        return
            if parsed.path == "/api/rows":
                board = (query.get("board") or [""])[0]
                limit = int((query.get("limit") or ["30"])[0])
                self._json({"rows": dashboard.rows(board, limit)})
                return
            if parsed.path == "/api/health":
                self._json({"ok": True, "read_only": True})
                return
            self._json({"error": "not found"}, status=404)

        def do_POST(self) -> None:  # noqa: N802 - http.server naming
            self._json({"error": "this dashboard is read-only"}, status=405)

    return Handler


def serve(dashboard: Dashboard, port: int = 8787) -> None:
    """Run the read-only dashboard until interrupted."""
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(dashboard))
    print(
        f"热爬虫只读看板 http://127.0.0.1:{port} config={dashboard.config}", flush=True
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
