"""Tests for canonical config alignment, layer composition, inferred timestamps,
runner observation callbacks, and read-only board metadata projection.
"""

from __future__ import annotations

import hashlib
import json
import os
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
import threading

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from hot_crawler.cli import main
from hot_crawler.dashboard import Dashboard, make_handler
from hot_crawler.jobs import Job, JobConfigError, load_job_layers, load_jobs, write_jobs
from hot_crawler.projection import (
    META_FILENAME,
    SCHEMA_VERSION,
    list_projected_boards,
    project_board_meta,
    write_board_meta,
)
from hot_crawler.records import build_rows
from hot_crawler.runner import Runner
from hot_crawler.schema import HOT_SCHEMA
from hot_crawler.store import load_rows, save_rows
from hot_crawler.transport import OpenCliError

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / "crawlers.json"
PACKAGED_CONFIG = ROOT / "src" / "hot_crawler" / "crawlers.json"


class FakeTransport:
    """Offline transport returning canned payloads or invoking a callback."""

    def __init__(self, responder) -> None:
        self.responder = responder
        self.calls: list[list[str]] = []

    def payload(self, argv: list[str], timeout: float | None = None):
        self.calls.append(argv)
        if callable(self.responder):
            return self.responder(argv)
        return self.responder


def _write_json(path: Path, jobs: list[dict]) -> Path:
    path.write_text(json.dumps({"jobs": jobs}, ensure_ascii=False), encoding="utf-8")
    return path


# -- 1. Canonical 11-job parity & timezone ------------------------------


def test_shipped_and_packaged_configs_are_synced_with_expected_parity():
    assert CONFIG.read_bytes() == PACKAGED_CONFIG.read_bytes()
    jobs = load_jobs(CONFIG)
    assert len(jobs) == 11
    by_id = {job.id: job for job in jobs}

    holders = by_id["eastmoney-holders"]
    assert len(holders.keywords) == 46
    assert "600030" in holders.keywords
    assert len(set(holders.keywords)) == 46

    assert by_id["eastmoney-kuaixun"].timezone == "+08:00"
    assert by_id["sinafinance-news"].timezone == "+08:00"
    assert by_id["eastmoney-us-kline"].timezone == ""


@pytest.mark.parametrize("tz", ["", "Z", "+00:00", "+08:00", "-05:30", "+23:59", "-23:59"])
def test_job_timezone_accepts_valid_offsets(tz):
    job = Job(id="tz-ok", argv=["a"], board="b", timezone=tz)
    assert job.timezone == tz


@pytest.mark.parametrize("bad_tz", ["+24:00", "-24:00", "+08:60", "UTC", "08:00", "+8:00", 8])
def test_job_timezone_rejects_invalid_values(bad_tz):
    with pytest.raises(JobConfigError, match="timezone"):
        Job(id="tz-bad", argv=["a"], board="b", timezone=bad_tz)  # type: ignore[arg-type]


def test_write_jobs_round_trips_timezone_and_omits_empty(tmp_path):
    path = tmp_path / "crawlers.json"
    with_tz = Job(id="a", argv=["x"], board="ba", timezone="+08:00")
    without_tz = Job(id="b", argv=["y"], board="bb")
    write_jobs([with_tz, without_tz], path)

    raw = json.loads(path.read_text(encoding="utf-8"))
    assert raw["jobs"][0]["timezone"] == "+08:00"
    assert "timezone" not in raw["jobs"][1]
    assert load_jobs(path) == [with_tz, without_tz]


# -- 2. Layer composition (load_job_layers) -----------------------------


def test_load_job_layers_composes_in_order_and_skips_missing(tmp_path):
    base = _write_json(
        tmp_path / "base.json",
        [{"id": "a", "argv": ["x"], "board": "board-a", "timezone": "+08:00"}],
    )
    overlay = _write_json(
        tmp_path / "overlay.json",
        [{"id": "b", "argv": ["y"], "board": "board-b"}],
    )
    missing = tmp_path / "optional-missing.json"

    jobs = load_job_layers(base, missing, overlay)
    assert [job.id for job in jobs] == ["a", "b"]
    assert [job.board for job in jobs] == ["board-a", "board-b"]
    assert jobs[0].timezone == "+08:00"


def test_load_job_layers_rejects_duplicate_job_id(tmp_path):
    base = _write_json(
        tmp_path / "base.json",
        [{"id": "dup", "argv": ["x"], "board": "board-a"}],
    )
    overlay = _write_json(
        tmp_path / "overlay.json",
        [{"id": "dup", "argv": ["y"], "board": "board-b"}],
    )
    with pytest.raises(ValueError, match="duplicate job id 'dup'"):
        load_job_layers(base, overlay)


def test_load_job_layers_rejects_duplicate_board(tmp_path):
    base = _write_json(
        tmp_path / "base.json",
        [{"id": "job-1", "argv": ["x"], "board": "shared-board"}],
    )
    overlay = _write_json(
        tmp_path / "overlay.json",
        [{"id": "job-2", "argv": ["y"], "board": "shared-board"}],
    )
    with pytest.raises(ValueError, match="duplicate board 'shared-board'"):
        load_job_layers(base, overlay)


# -- 3. Schema, timestamp_inferred, and legacy Parquet compatibility ----


def test_hot_schema_has_29_columns_ending_with_timestamp_inferred():
    assert len(HOT_SCHEMA) == 29
    last = HOT_SCHEMA[-1]
    assert last.name == "timestamp_inferred"
    assert last.type == pa.bool_()


def test_build_rows_sets_timestamp_inferred_for_date_hint_and_date_in_url():
    hint_job = Job(
        id="hinted",
        argv=["src"],
        board="b-hint",
        fields={"title": "title", "date": "time", "date_hint": "fallback_time"},
        key="title",
        date="source",
    )
    hint_rows = build_rows(
        [
            {"title": "verified", "time": "2026-12-01 09:30:00", "fallback_time": "2026-11-30"},
            {"title": "fallback", "time": "刚刚", "fallback_time": "2026-12-01 08:00:00"},
            {"title": "undated", "time": "刚刚", "fallback_time": "未知"},
        ],
        hint_job,
    )
    by_title = {r["title"]: r for r in hint_rows}
    assert by_title["verified"]["created_at"] == "2026-12-01 09:30"
    assert by_title["verified"]["source_at"] == "2026-12-01 09:30"
    assert by_title["verified"]["timestamp_inferred"] is False

    assert by_title["fallback"]["created_at"] == "2026-12-01 08:00"
    assert by_title["fallback"]["source_at"] is None
    assert by_title["fallback"]["timestamp_inferred"] is True

    assert by_title["undated"]["created_at"] == ""
    assert by_title["undated"]["source_at"] is None
    assert by_title["undated"]["timestamp_inferred"] is False

    url_job = Job(
        id="url-dated",
        argv=["src"],
        board="b-url",
        fields={"title": "title", "url": "url", "date": "date"},
        key="url",
        date="source",
        date_in_url=True,
    )
    url_rows = build_rows(
        [
            {"title": "from-url", "url": "https://example.com/2026-12-15/doc.html", "date": ""},
            {"title": "from-src", "url": "https://example.com/2026-12-15/doc2.html", "date": "2026-12-16 10:00"},
        ],
        url_job,
    )
    by_url_title = {r["title"]: r for r in url_rows}
    assert by_url_title["from-url"]["created_at"] == "2026-12-15"
    assert by_url_title["from-url"]["source_at"] is None
    assert by_url_title["from-url"]["timestamp_inferred"] is True
    assert by_url_title["from-src"]["created_at"] == "2026-12-16 10:00"
    assert by_url_title["from-src"]["timestamp_inferred"] is False


def test_load_rows_and_save_rows_handle_legacy_23_and_28_col_parquet(tmp_path):
    legacy_23_schema = pa.schema(list(HOT_SCHEMA)[:23])
    legacy_28_schema = pa.schema(list(HOT_SCHEMA)[:28])

    dir23 = tmp_path / "legacy-23"
    dir23.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "code": "c23",
                    "url": "https://example.com/1",
                    "board": "legacy-23",
                    "title": "old23",
                    "floor": 1,
                    "uid": "u1",
                    "author": "a1",
                    "created_at": "2026-11-01 10:00",
                    "text": "body",
                    "n_img": 0,
                    "source": "s",
                    "kind": "snapshot",
                    "source_at": "2026-11-01 10:00",
                }
            ],
            schema=legacy_23_schema,
        ),
        dir23 / "rows.parquet",
    )

    dir28 = tmp_path / "legacy-28"
    dir28.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "code": "c28",
                    "url": "https://example.com/2",
                    "board": "legacy-28",
                    "title": "old28",
                    "floor": 1,
                    "uid": "u2",
                    "author": "a2",
                    "created_at": "2026-11-02 10:00",
                    "text": "body28",
                    "n_img": 0,
                    "source": "s",
                    "kind": "snapshot",
                    "source_at": "2026-11-02 10:00",
                    "total_tokens": 500,
                }
            ],
            schema=legacy_28_schema,
        ),
        dir28 / "rows.parquet",
    )

    rows23 = load_rows("legacy-23", tmp_path)
    assert len(rows23) == 1
    assert rows23[0]["timestamp_inferred"] is False
    assert rows23[0]["total_tokens"] is None
    assert rows23[0]["input_price"] is None

    rows28 = load_rows("legacy-28", tmp_path)
    assert len(rows28) == 1
    assert rows28[0]["timestamp_inferred"] is False
    assert rows28[0]["total_tokens"] == 500

    # Merging a new row into a legacy 23-col file upgrades cleanly to 29 cols.
    save_rows(
        [
            {
                "code": "c23-new",
                "board": "legacy-23",
                "title": "new23",
                "created_at": "2026-11-03 10:00",
                "timestamp_inferred": True,
            }
        ],
        "legacy-23",
        tmp_path,
    )
    upgraded = pq.ParquetFile(dir23 / "rows.parquet").schema_arrow
    assert len(upgraded) == 29
    assert {r["code"]: r["timestamp_inferred"] for r in load_rows("legacy-23", tmp_path)} == {
        "c23": False,
        "c23-new": True,
    }


def test_save_rows_merge_clears_and_preserves_timestamp_inferred(tmp_path):
    # 1) Refreshed row with verified source_at clears timestamp_inferred to False.
    save_rows(
        [
            {
                "code": "doc1",
                "board": "b",
                "title": "t",
                "created_at": "2026-12-01",
                "kind": "snapshot",
                "source_at": None,
                "timestamp_inferred": True,
            }
        ],
        "b",
        tmp_path,
    )
    assert load_rows("b", tmp_path)[0]["timestamp_inferred"] is True

    save_rows(
        [
            {
                "code": "doc1",
                "board": "b",
                "title": "t",
                "created_at": "2026-12-01 09:00",
                "kind": "snapshot",
                "source_at": "2026-12-01 09:00",
                "timestamp_inferred": True,  # verified source_at must clear this
            }
        ],
        "b",
        tmp_path,
    )
    refreshed = load_rows("b", tmp_path)[0]
    assert refreshed["source_at"] == "2026-12-01 09:00"
    assert refreshed["timestamp_inferred"] is False

    # 2) For kind == "post", preserving prior source_at preserves prior timestamp_inferred.
    save_rows(
        [
            {
                "code": "post1",
                "board": "posts",
                "title": "p",
                "created_at": "2026-12-02 11:00",
                "kind": "post",
                "source_at": "2026-12-02 11:00",
                "likes": 10,
                "timestamp_inferred": False,
            }
        ],
        "posts",
        tmp_path,
    )
    save_rows(
        [
            {
                "code": "post1",
                "board": "posts",
                "title": "p",
                "created_at": "2026-12-02",
                "kind": "post",
                "source_at": None,
                "likes": None,
                "timestamp_inferred": True,
            }
        ],
        "posts",
        tmp_path,
    )
    post = load_rows("posts", tmp_path)[0]
    assert post["source_at"] == "2026-12-02 11:00"
    assert post["likes"] == 10
    assert post["timestamp_inferred"] is False


# -- 4. Runner on_records observation hook ------------------------------


def test_runner_on_records_fires_before_build_and_save_on_success(monkeypatch, tmp_path):
    events: list[str] = []
    seen: list[tuple] = []

    import hot_crawler.runner as runner_mod

    real_build = runner_mod.build_rows
    real_save = runner_mod.save_rows

    def traced_build(*args, **kwargs):
        events.append("build_rows")
        return real_build(*args, **kwargs)

    def traced_save(*args, **kwargs):
        events.append("save_rows")
        return real_save(*args, **kwargs)

    def on_records(job, keyword, records, argv, error):
        events.append("on_records")
        seen.append((job.id, keyword, records, argv, error))

    monkeypatch.setattr(runner_mod, "build_rows", traced_build)
    monkeypatch.setattr(runner_mod, "save_rows", traced_save)

    job = Job(
        id="wire",
        argv=["src", "fetch", "{keyword}"],
        board="cn-wire",
        fields={"title": "title", "date": "time"},
        key="title",
        date="source",
        keywords=["alpha"],
    )
    raw = [{"title": "hello", "time": "2026-12-10 09:00"}]
    runner = Runner(
        transport=FakeTransport({"ok": True, "data": raw}),
        on_records=on_records,
    )
    result = runner.run_job(job, tmp_path)
    assert result.status == "success"
    assert events == ["on_records", "build_rows", "save_rows"]
    assert len(seen) == 1
    job_id, kw, recs, argv, err = seen[0]
    assert job_id == "wire"
    assert kw == "alpha"
    assert recs == raw
    assert argv == ["src", "fetch", "alpha"]
    assert err is None


def test_runner_on_records_fires_on_transport_and_extraction_failures(tmp_path):
    seen: list[tuple] = []

    def on_records(job, keyword, records, argv, error):
        seen.append((job.id, keyword, records, argv, error))

    def responder(argv):
        if "bad-transport" in argv:
            raise OpenCliError("upstream timeout")
        if "bad-payload" in argv:
            return {"ok": True, "data": "not-a-list"}
        return {"ok": True, "data": [{"title": "ok"}]}

    job = Job(
        id="multi",
        argv=["src", "{keyword}"],
        board="b-multi",
        fields={"title": "title"},
        key="title",
        keywords=["bad-transport", "bad-payload", "good"],
    )
    runner = Runner(
        transport=FakeTransport(responder),
        keyword_workers=1,
        on_records=on_records,
    )
    result = runner.run_job(job, tmp_path)
    assert result.status == "partial"
    assert len(seen) == 3

    by_kw = {kw: (recs, argv, err) for _, kw, recs, argv, err in seen}
    assert by_kw["bad-transport"][0] is None
    assert by_kw["bad-transport"][1] == ["src", "bad-transport"]
    assert isinstance(by_kw["bad-transport"][2], OpenCliError)

    assert by_kw["bad-payload"][0] is None
    assert by_kw["bad-payload"][1] == ["src", "bad-payload"]
    assert isinstance(by_kw["bad-payload"][2], ValueError)

    assert by_kw["good"][0] == [{"title": "ok"}]
    assert by_kw["good"][2] is None


# -- 5. Read-only board projection (meta.json) --------------------------


def test_projection_meta_atomic_write_and_read_only_listing(tmp_path, monkeypatch):
    job = Job(
        id="sina-roll",
        argv=["sinafinance", "rolling-news"],
        board="cn-sina-rolling",
        fields={"title": "title", "url": "url", "date": "date"},
        key="url",
        date="source",
        date_in_url=True,
        market="china",
        timezone="+08:00",
    )
    transport = FakeTransport(
        {
            "ok": True,
            "data": [
                {
                    "title": "inferred-doc",
                    "url": "https://example.com/2026-12-20/a.html",
                    "date": "",
                },
                {
                    "title": "verified-doc",
                    "url": "https://example.com/2026-12-21/b.html",
                    "date": "2026-12-21 14:30:00",
                },
            ],
        }
    )
    result = Runner(transport=transport).run_job(job, tmp_path)
    assert result.status == "success"

    board_dir = tmp_path / job.board
    meta_path = board_dir / META_FILENAME
    parquet_path = board_dir / "rows.parquet"
    assert meta_path.is_file()
    assert not list(board_dir.glob("*.tmp"))

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    compat_v1_keys = {
        "schema_version",
        "board",
        "job_id",
        "market",
        "kind",
        "timezone",
        "row_count",
        "inferred_timestamp_rows",
        "latest_created_at",
        "latest_captured_at",
        "rows_parquet_sha256",
        "updated_at",
    }
    phase2_keys = {
        "compat_version",
        "parquet_file",
        "parquet_sha256",
        "parquet_bytes",
        "columns",
        "observed_at_min",
        "observed_at_max",
        "created_at_min",
        "created_at_max",
        "body_sha256",
        "listing_mode",
        "freshness_ttl_s",
        "invalidation_epoch",
        "timestamp_inferred_count",
        "timestamp_inferred_ratio",
        "projected_files",
    }
    assert set(meta.keys()) == (compat_v1_keys | phase2_keys)
    assert meta["schema_version"] == SCHEMA_VERSION == "hot-board/2"
    assert meta["compat_version"] == "hot-board/1"
    assert meta["board"] == "cn-sina-rolling"
    assert meta["job_id"] == "sina-roll"
    assert meta["market"] == "china"
    assert meta["kind"] == "snapshot"
    assert meta["timezone"] == "+08:00"
    assert meta["row_count"] == 2
    assert meta["inferred_timestamp_rows"] == 1
    assert meta["latest_created_at"] == "2026-12-21 14:30"
    assert meta["rows_parquet_sha256"] == hashlib.sha256(parquet_path.read_bytes()).hexdigest()

    # Strictly read-only listing must not create or mutate any files.
    empty_board = tmp_path / "unprojected-board"
    empty_board.mkdir()
    before_files = sorted(str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*"))
    projected = list_projected_boards(tmp_path)
    after_files = sorted(str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*"))
    assert before_files == after_files
    assert len(projected) == 1
    assert projected[0]["board"] == "cn-sina-rolling"
    assert not (empty_board / META_FILENAME).exists()

    # Atomic failure preserves previous meta.json and cleans up .tmp.
    original_bytes = meta_path.read_bytes()

    def refuse_replace(*_args, **_kwargs):
        raise PermissionError("replace refused")

    monkeypatch.setattr(os, "replace", refuse_replace)
    with pytest.raises(PermissionError):
        write_board_meta(board_dir, job=job, updated_at="2026-12-28T00:00:00Z")
    assert meta_path.read_bytes() == original_bytes
    assert not list(board_dir.glob("*.tmp"))


def test_project_board_meta_is_read_only_and_cli_dashboard_expose_it(tmp_path, capsys):
    board_dir = tmp_path / "custom-board"
    save_rows(
        [
            {
                "code": "r1",
                "board": "custom-board",
                "title": "one",
                "created_at": "2026-12-22 10:00",
                "kind": "snapshot",
                "timestamp_inferred": False,
            }
        ],
        "custom-board",
        tmp_path,
    )
    # project_board_meta does not write meta.json on its own.
    computed = project_board_meta(board_dir, updated_at="2026-12-28T01:00:00Z")
    assert not (board_dir / META_FILENAME).exists()
    assert computed["board"] == "custom-board"
    assert computed["row_count"] == 1
    assert computed["latest_captured_at"] == "2026-12-28T01:00:00Z"

    write_board_meta(board_dir, updated_at="2026-12-28T01:00:00Z")
    assert main(["--store", str(tmp_path), "boards", "--projected", "--json"]) == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert len(cli_payload) == 1
    assert cli_payload[0]["board"] == "custom-board"
    assert cli_payload[0]["schema_version"] == "hot-board/2"

    assert main(["--store", str(tmp_path), "boards", "--projected"]) == 0
    table_out = capsys.readouterr().out
    assert "BOARD" in table_out
    assert "custom-board" in table_out

    # Read-only dashboard endpoint
    dashboard = Dashboard(tmp_path / "crawlers.json", tmp_path)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(dashboard))
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    conn = HTTPConnection(*server.server_address, timeout=5)
    try:
        conn.request("GET", "/api/projected")
        response = conn.getresponse()
        assert response.status == 200
        body = json.loads(response.read())
        assert len(body["boards"]) == 1
        assert body["boards"][0]["board"] == "custom-board"
    finally:
        conn.close()
        server.shutdown()
        worker.join()
