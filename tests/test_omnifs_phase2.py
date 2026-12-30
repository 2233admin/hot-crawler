"""Comprehensive tests for OmniFS Phase 2 decoupling capabilities.

Covers:
1. Content-addressed immutable BodyStore (write-once, corruption, OfflineMiss)
2. Declarative JobNeeds vs host GrantPolicy boundary with zero side effects
3. Full read-only projection tree (meta.json, latest.jsonl, by_date/index.json),
   host root markers, EpochFence, and atomic ProjectionTransition rollback
4. Strictly non-creating, non-repairing OfflineReadView and cache_only Runner
5. Zero-network Runner.replay_from_body_store
6. Structured JSONL and in-memory telemetry sinks
7. CLI extensions (--telemetry-jsonl, replay, boards --cache-only)
8. Dashboard read-only projected endpoints (/api/projected/<board>/latest & /dates)
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import threading
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

import hot_crawler
from hot_crawler import (
    BY_DATE_DIR,
    BY_DATE_INDEX,
    LATEST_FILENAME,
    META_FILENAME,
    PROJECTION_SCHEMA_VERSION,
    SCHEMA_VERSION,
    BodyCorruptError,
    BodyStore,
    EpochFence,
    GrantDeniedError,
    GrantPolicy,
    Job,
    JobConfigError,
    JobNeeds,
    JsonlTelemetrySink,
    MemoryTelemetrySink,
    OfflineMissError,
    OfflineReadView,
    ProjectionCorruptError,
    ProjectionTransition,
    Runner,
    StaleTransitionError,
    TelemetrySink,
    check_job_grants,
    load_jobs,
    load_rows,
    save_rows,
    write_board_meta,
    write_jobs,
)
from hot_crawler.cli import main
from hot_crawler.dashboard import Dashboard, make_handler


class RecordingTransport:
    """Fake transport that counts calls and returns canned payloads."""

    def __init__(self, payload=None, *, fail: bool = False) -> None:
        self.payload_data = payload if payload is not None else {"ok": True, "data": []}
        self.fail = fail
        self.calls: list[list[str]] = []

    def payload(self, argv: list[str], timeout: float | None = None):
        self.calls.append(argv)
        if self.fail:
            raise AssertionError("transport must not be invoked")
        if callable(self.payload_data):
            return self.payload_data(argv)
        return self.payload_data


# -- 1. BodyStore --------------------------------------------------------


def test_body_store_write_once_and_canonical_json(tmp_path):
    store = BodyStore(tmp_path)
    # Non-creating reads on empty root
    assert store.list_hashes() == []
    assert not (tmp_path / "_bodies").exists()
    fake_hash = "0" * 64
    assert store.exists(fake_hash) is False
    assert not (tmp_path / "_bodies").exists()

    # Key order in payload must yield identical canonical hash
    h1 = store.put_json({"b": 2, "a": "中文"})
    h2 = store.put_json({"a": "中文", "b": 2})
    assert h1 == h2
    body_path = tmp_path / "_bodies" / h1[:2] / f"{h1}.json"
    assert body_path.is_file()
    stat_before = body_path.stat()

    # Second put_json is write-once (does not replace existing file inode)
    assert store.put_json({"a": "中文", "b": 2}) == h1
    assert body_path.stat().st_ino == stat_before.st_ino
    assert store.exists(h1) is True
    assert store.get_json(h1) == {"a": "中文", "b": 2}
    assert store.get_bytes(h1) == b'{"a":"\xe4\xb8\xad\xe6\x96\x87","b":2}'

    # Raw bytes via put_bytes
    raw = b"\x00raw-payload\xff"
    hb = store.put_bytes(raw)
    bin_path = tmp_path / "_bodies" / hb[:2] / f"{hb}.bin"
    assert bin_path.is_file()
    assert store.get_bytes(hb) == raw
    assert store.list_hashes() == sorted([h1, hb])


def test_body_store_missing_and_corruption_never_mutates_disk(tmp_path):
    absent_root = tmp_path / "does-not-exist"
    absent_store = BodyStore(absent_root)
    with pytest.raises(OfflineMissError):
        absent_store.get_json("a" * 64)
    with pytest.raises(OfflineMissError):
        absent_store.get_bytes("not-a-sha256")
    assert not absent_root.exists()

    store = BodyStore(tmp_path / "live")
    h_json = store.put_json({"k": "v"})
    target = tmp_path / "live" / "_bodies" / h_json[:2] / f"{h_json}.json"
    # Tamper bytes on disk
    tampered = b'{"k":"tampered"}'
    target.write_bytes(tampered)
    with pytest.raises(BodyCorruptError, match="integrity"):
        store.get_json(h_json)
    with pytest.raises(BodyCorruptError, match="integrity"):
        store.get_bytes(h_json)
    # Never repairs corruption
    assert target.read_bytes() == tampered

    # Valid hash of invalid JSON stored as .bin -> get_json raises BodyCorruptError
    bad_json = b"{not valid json"
    h_bad = store.put_bytes(bad_json)
    assert store.get_bytes(h_bad) == bad_json
    with pytest.raises(BodyCorruptError, match="invalid JSON"):
        store.get_json(h_bad)


# -- 2. JobNeeds & GrantPolicy -------------------------------------------


def test_job_needs_validation_and_config_round_trip(tmp_path):
    with pytest.raises(ValueError, match="auth"):
        JobNeeds(auth="oauth")
    with pytest.raises(ValueError, match="listing_mode"):
        JobNeeds(listing_mode="incremental")
    with pytest.raises(JobConfigError, match="auth"):
        Job(id="bad", argv=["x"], board="b", needs={"auth": "bad"})  # type: ignore[arg-type]

    default_job = Job(id="j1", argv=["eastmoney", "kuaixun"], board="b1")
    custom_job = Job(
        id="j2",
        argv=["sinafinance", "news"],
        board="b2",
        needs=JobNeeds(
            auth="session",
            allowed_domains=("finance.sina.com.cn",),
            listing_mode="exhaustive",
        ),
    )
    assert default_job.command == ["eastmoney", "kuaixun"]
    cfg = tmp_path / "crawlers.json"
    write_jobs([default_job, custom_job], cfg)
    raw = json.loads(cfg.read_text(encoding="utf-8"))
    assert "needs" not in raw["jobs"][0]
    assert raw["jobs"][1]["needs"] == {
        "auth": "session",
        "allowed_domains": ["finance.sina.com.cn"],
        "listing_mode": "exhaustive",
    }
    assert load_jobs(cfg) == [default_job, custom_job]


def test_grant_policy_checks_and_zero_side_effects_on_denial(tmp_path):
    session_job = Job(
        id="priv",
        argv=["eastmoney", "holders"],
        board="b-priv",
        needs=JobNeeds(auth="session", allowed_domains=("em.example.com",)),
    )
    sina_job = Job(
        id="sina",
        argv=["sinafinance", "news"],
        board="b-sina",
        fields={"title": "title"},
        needs=JobNeeds(auth="none", allowed_domains=("sina.example.com",)),
    )
    other_cmd_job = Job(
        id="toutiao",
        argv=["toutiao", "hot"],
        board="b-tt",
    )

    policy = GrantPolicy(
        allow_session=False,
        allowed_domains=("sina.example.com",),
        allowed_commands=("eastmoney", "sina"),
    )

    # Session denied
    with pytest.raises(GrantDeniedError) as exc_info:
        check_job_grants(session_job, policy)
    assert exc_info.value.job_id == "priv"
    assert exc_info.value.needed == "session"
    assert exc_info.value.granted is False

    # Domain denied (even if session allowed)
    with pytest.raises(GrantDeniedError) as exc_dom:
        check_job_grants(
            session_job,
            GrantPolicy(allow_session=True, allowed_domains=("sina.example.com",)),
        )
    assert exc_dom.value.job_id == "priv"
    assert exc_dom.value.needed == ("em.example.com",)
    assert exc_dom.value.granted == ("sina.example.com",)

    # Command prefix denied
    with pytest.raises(GrantDeniedError) as exc_cmd:
        check_job_grants(other_cmd_job, policy)
    assert exc_cmd.value.job_id == "toutiao"
    assert exc_cmd.value.needed == "toutiao"
    assert exc_cmd.value.granted == ("eastmoney", "sina")

    # Command prefix allowed ("sina" matches "sinafinance")
    check_job_grants(sina_job, policy)

    # Runner enforces grant policy BEFORE transport, store, or body_store
    store_dir = tmp_path / "store"
    body_store = BodyStore(store_dir)
    sink = MemoryTelemetrySink()
    transport = RecordingTransport(fail=True)
    runner = Runner(
        transport=transport,
        grant_policy=policy,
        body_store=body_store,
        telemetry=sink,
    )
    with pytest.raises(GrantDeniedError):
        runner.run_job(session_job, store_dir)
    assert transport.calls == []
    assert not store_dir.exists()
    assert sink.events_of("grant_denied")[0]["job_id"] == "priv"


# -- 3. Projection tree, EpochFence, ProjectionTransition ----------------


def test_projection_tree_sorting_by_date_markers_and_epoch_fence(tmp_path):
    store = tmp_path / "store"
    board = "cn-test"
    parquet_path = save_rows(
        [
            {
                "code": "c1",
                "board": board,
                "title": "old",
                "created_at": "2026-12-20 09:00",
                "timestamp_inferred": False,
            },
            {
                "code": "c2",
                "board": board,
                "title": "inferred",
                "created_at": "2026-12-20",
                "timestamp_inferred": True,
            },
            {
                "code": "c3",
                "board": board,
                "title": "unparsed",
                "created_at": "",
                "timestamp_inferred": False,
            },
        ],
        board,
        store,
    )
    rows_for_sort = [
        {
            "id": "b",
            "observed_at": "2026-12-21T10:00:00Z",
            "rank": 2,
            "created_at": "2026-12-20 09:00",
            "timestamp_inferred": False,
        },
        {
            "id": "a",
            "observed_at": "2026-12-21T10:00:00Z",
            "rank": 1,
            "created_at": "2026-12-20",
            "timestamp_inferred": True,
        },
        {
            "id": "c",
            "observed_at": "2026-12-19T10:00:00Z",
            "rank": 1,
            "created_at": "not-a-date",
            "timestamp_inferred": False,
        },
        {
            "id": "aa",
            "observed_at": "2026-12-21T10:00:00Z",
            "rank": 1,
            "created_at": "2026-12-21 12:00",
            "timestamp_inferred": False,
        },
    ]

    fence = EpochFence()
    assert fence.current(board) == 0
    meta1 = ProjectionTransition(
        board=board,
        store=store,
        parquet_path=parquet_path,
        rows=rows_for_sort,
        expected_epoch=0,
        fence=fence,
        body_sha256="f" * 64,
        listing_mode="exhaustive",
        freshness_ttl_s=300,
    ).commit()

    assert fence.current(board) == 1
    assert meta1["schema_version"] == PROJECTION_SCHEMA_VERSION == "hot-board/2"
    assert meta1["compat_version"] == "hot-board/1"
    assert meta1["invalidation_epoch"] == 1
    assert meta1["body_sha256"] == "f" * 64
    assert meta1["listing_mode"] == "exhaustive"
    assert meta1["freshness_ttl_s"] == 300
    assert meta1["timestamp_inferred_count"] == 1
    assert meta1["timestamp_inferred_ratio"] == pytest.approx(0.25)
    assert meta1["projected_files"] == [
        META_FILENAME,
        LATEST_FILENAME,
        f"{BY_DATE_DIR}/{BY_DATE_INDEX}",
    ]
    assert meta1["parquet_file"] == "rows.parquet"
    assert meta1["parquet_bytes"] == parquet_path.stat().st_size

    # Host-owned root markers exist
    assert (store / ".gitignore").is_file()
    assert "*.tmp" in (store / ".gitignore").read_text(encoding="utf-8")
    assert (store / "PROJECTION_READONLY.txt").is_file()

    # latest.jsonl ordering: observed_at desc, rank asc, id asc
    view = OfflineReadView(store)
    latest = view.read_latest_jsonl(board)
    assert [r["id"] for r in latest] == ["a", "aa", "b", "c"]
    assert len(view.read_latest_jsonl(board, limit=2)) == 2

    # by_date/index.json aggregation
    by_date = view.read_by_date(board)
    assert by_date == {
        "schema_version": "hot-board-dates/1",
        "board": board,
        "invalidation_epoch": 1,
        "dates": {
            "2026-12-20": {"total": 2, "verified": 1, "inferred": 1},
            "2026-12-21": {"total": 1, "verified": 1, "inferred": 0},
        },
        "unparsed_count": 1,
    }

    # StaleTransitionError when expected_epoch is outdated
    with pytest.raises(StaleTransitionError):
        ProjectionTransition(
            board=board,
            store=store,
            parquet_path=parquet_path,
            rows=rows_for_sort[:1],
            expected_epoch=0,
            fence=fence,
        ).commit()
    assert fence.current(board) == 1
    assert view.read_board_meta(board)["invalidation_epoch"] == 1


def test_projection_transition_mid_commit_error_carries_no_effects(tmp_path, monkeypatch):
    store = tmp_path / "store"
    board = "cn-atomic"
    board_dir = store / board
    fence = EpochFence()

    meta1 = ProjectionTransition(
        board=board,
        store=store,
        rows=[{"id": "v1", "created_at": "2026-12-20 08:00"}],
        expected_epoch=0,
        fence=fence,
    ).commit()
    assert meta1["invalidation_epoch"] == 1

    orig_meta = (board_dir / META_FILENAME).read_bytes()
    orig_latest = (board_dir / LATEST_FILENAME).read_bytes()
    orig_dates = (board_dir / BY_DATE_DIR / BY_DATE_INDEX).read_bytes()

    real_replace = os.replace
    calls = 0

    def fail_on_second_replace(src, dst):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("disk full mid-commit")
        return real_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail_on_second_replace)
    with pytest.raises(OSError, match="disk full mid-commit"):
        ProjectionTransition(
            board=board,
            store=store,
            rows=[{"id": "v2", "created_at": "2026-12-21 09:00"}],
            expected_epoch=1,
            fence=fence,
        ).commit()

    # Prior committed projection must be completely restored and epoch unchanged
    assert fence.current(board) == 1
    assert (board_dir / META_FILENAME).read_bytes() == orig_meta
    assert (board_dir / LATEST_FILENAME).read_bytes() == orig_latest
    assert (board_dir / BY_DATE_DIR / BY_DATE_INDEX).read_bytes() == orig_dates
    assert not list(board_dir.rglob("*.tmp"))


# -- 4. OfflineReadView & cache_only Runner ------------------------------


def test_offline_read_view_non_creating_and_corruption_errors(tmp_path):
    absent = tmp_path / "nonexistent-store"
    view = OfflineReadView(absent)
    assert view.list_boards() == []
    with pytest.raises(OfflineMissError):
        view.read_board_meta("missing")
    with pytest.raises(OfflineMissError):
        view.read_latest_jsonl("missing")
    with pytest.raises(OfflineMissError):
        view.read_by_date("missing")
    with pytest.raises(OfflineMissError):
        view.read_body("a" * 64)
    assert not absent.exists()

    # Also supports board=<board> directory layout
    store = tmp_path / "hive-style"
    hive_dir = store / "board=cn-hive"
    write_board_meta(
        hive_dir,
        rows=[{"code": "h1", "created_at": "2026-12-22 10:00", "title": "hive"}],
    )
    hview = OfflineReadView(store)
    assert hview.read_board_meta("cn-hive")["board"] == "cn-hive"
    assert hview.read_latest_jsonl("cn-hive")[0]["code"] == "h1"
    assert hview.read_by_date("cn-hive")["dates"]["2026-12-22"]["total"] == 1
    assert [b["board"] for b in hview.list_boards()] == ["cn-hive"]

    # Corrupt latest.jsonl -> ProjectionCorruptError
    (hive_dir / LATEST_FILENAME).write_text("{broken jsonl\n", encoding="utf-8")
    with pytest.raises(ProjectionCorruptError):
        hview.read_latest_jsonl("cn-hive")

    # Corrupt by_date/index.json -> ProjectionCorruptError
    (hive_dir / BY_DATE_DIR / BY_DATE_INDEX).write_text("[]", encoding="utf-8")
    with pytest.raises(ProjectionCorruptError):
        hview.read_by_date("cn-hive")

    # Corrupt meta.json (missing required key) -> ProjectionCorruptError
    (hive_dir / META_FILENAME).write_text('{"board": "cn-hive"}', encoding="utf-8")
    with pytest.raises(ProjectionCorruptError):
        hview.read_board_meta("cn-hive")
    with pytest.raises(ProjectionCorruptError):
        hview.list_boards()


def test_runner_cache_only_mode(tmp_path):
    store = tmp_path / "store"
    job = Job(
        id="wire",
        argv=["eastmoney", "kuaixun"],
        board="cn-wire",
        fields={"title": "title", "date": "time"},
        key="title",
        date="source",
    )
    poison = RecordingTransport(fail=True)
    cache_runner = Runner(transport=poison, cache_only=True)
    with pytest.raises(OfflineMissError):
        cache_runner.run_job(job, store)
    assert poison.calls == []
    assert not store.exists()

    # Populate once via live runner, then read back via cache_only runner
    live = Runner(
        transport=RecordingTransport(
            {"ok": True, "data": [{"title": "cached item", "time": "2026-12-23 09:00"}]}
        ),
        body_store=BodyStore(store),
    )
    live_res = live.run_job(job, store)
    assert live_res.status == "success"
    assert live_res.body_sha256 is not None

    sink = MemoryTelemetrySink()
    cache_runner2 = Runner(transport=poison, cache_only=True, telemetry=sink)
    cached_res = cache_runner2.run_job(job, store)
    assert poison.calls == []
    assert cached_res.from_cache is True
    assert cached_res.rows == 1
    assert cached_res.body_sha256 == live_res.body_sha256
    assert sink.events_of("cache_only_hit")[0]["rows"] == 1


# -- 5. Replay from BodyStore + Telemetry --------------------------------


def test_runner_live_body_store_and_zero_network_replay_with_telemetry(tmp_path):
    store = tmp_path / "store"
    body_store = BodyStore(store)
    sink = MemoryTelemetrySink()
    job = Job(
        id="kuaixun",
        argv=["eastmoney", "kuaixun"],
        board="cn-kuaixun",
        fields={"title": "title", "date": "time"},
        key="title",
        date="source",
        needs=JobNeeds(auth="none", listing_mode="exhaustive"),
    )
    raw_payload = {
        "ok": True,
        "data": [
            {"title": "第一条", "time": "2026-12-24 09:30:00"},
            {"title": "第二条", "time": "2026-12-24 10:00:00"},
        ],
    }
    live_runner = Runner(
        transport=RecordingTransport(raw_payload),
        body_store=body_store,
        telemetry=sink,
        grant_policy=GrantPolicy(allowed_commands=("eastmoney",)),
    )
    live_res = live_runner.run_job(job, store)
    assert live_res.status == "success"
    assert live_res.body_sha256 is not None
    assert body_store.get_json(live_res.body_sha256) == raw_payload

    completed = sink.events_of("job_completed")[0]
    for metric in ("grant_ms", "fetch_ms", "body_store_ms", "parse_ms", "store_ms", "project_ms"):
        assert metric in completed and isinstance(completed[metric], float)

    # Replay into a brand-new store using ONLY the stored body (poisoned transport!)
    replay_store = tmp_path / "replay_store"
    seen_hooks: list[tuple] = []
    stream = io.StringIO()
    jsonl_sink = JsonlTelemetrySink(stream)
    assert isinstance(jsonl_sink, TelemetrySink)

    replay_runner = Runner(
        transport=RecordingTransport(fail=True),
        body_store=body_store,
        telemetry=jsonl_sink,
        on_records=lambda j, kw, recs, argv, err: seen_hooks.append((j.id, kw, len(recs or []), err)),
        store=replay_store,
        jobs=[job],
    )
    replay_res = replay_runner.replay_from_body_store(
        job.id,
        live_res.body_sha256,
        observed_at="2026-12-25T00:00:00Z",
    )
    assert replay_res.status == "success"
    assert replay_res.rows == 2
    assert seen_hooks == [("kuaixun", "", 2, None)]
    assert [r["code"] for r in load_rows(job.board, replay_store)] == [
        r["code"] for r in load_rows(job.board, store)
    ]

    meta = OfflineReadView(replay_store, body_store).read_board_meta(job.board)
    assert meta["body_sha256"] == live_res.body_sha256
    assert meta["listing_mode"] == "exhaustive"
    assert meta["updated_at"] == "2026-12-25T00:00:00Z"

    lines = [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]
    assert len(lines) == 1
    assert lines[0]["event"] == "job_replayed"
    assert lines[0]["ts"].endswith("Z")
    assert lines[0]["body_sha256"] == live_res.body_sha256


# -- 6. CLI extensions ---------------------------------------------------


def test_cli_replay_cache_only_and_telemetry_jsonl(tmp_path, capsys):
    store = tmp_path / "store"
    config = tmp_path / "crawlers.json"
    telemetry_path = tmp_path / "telemetry.jsonl"
    job = Job(
        id="demo",
        argv=["eastmoney", "kuaixun"],
        board="cn-demo",
        fields={"title": "title", "date": "time"},
        key="title",
        date="source",
    )
    write_jobs([job], config)
    sha = BodyStore(store).put_json(
        {"ok": True, "data": [{"title": "cli replay row", "time": "2026-12-26 11:00"}]}
    )

    rc = main(
        [
            "--config",
            str(config),
            "--store",
            str(store),
            "--telemetry-jsonl",
            str(telemetry_path),
            "--json",
            "replay",
            "demo",
            sha,
            "--observed-at",
            "2026-12-26T12:00:00Z",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out[0]["status"] == "success"
    assert out[0]["rows"] == 1
    assert out[0]["body_sha256"] == sha

    # Telemetry file populated
    events = [
        json.loads(line)
        for line in telemetry_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert events and events[0]["event"] == "job_replayed"

    # boards --cache-only reads via OfflineReadView
    rc_boards = main(["--store", str(store), "boards", "--cache-only", "--json"])
    assert rc_boards == 0
    boards = json.loads(capsys.readouterr().out)
    assert len(boards) == 1
    assert boards[0]["board"] == "cn-demo"
    assert boards[0]["body_sha256"] == sha

    # Missing digest returns exit code 2
    rc_miss = main(
        ["--config", str(config), "--store", str(store), "replay", "demo", "0" * 64]
    )
    assert rc_miss == 2
    assert "replay failed" in capsys.readouterr().err


# -- 7. Dashboard read-only projected endpoints --------------------------


def test_dashboard_projected_latest_and_dates_endpoints(tmp_path):
    store = tmp_path / "store"
    board = "cn-dash"
    write_board_meta(
        store / board,
        rows=[
            {
                "id": "r1",
                "observed_at": "2026-12-27T10:00:00Z",
                "rank": 1,
                "created_at": "2026-12-27 10:00",
                "timestamp_inferred": False,
            },
            {
                "id": "r2",
                "observed_at": "2026-12-27T09:00:00Z",
                "rank": 2,
                "created_at": "2026-12-27",
                "timestamp_inferred": True,
            },
        ],
    )

    dashboard = Dashboard(tmp_path / "crawlers.json", store)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(dashboard))
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    conn = HTTPConnection(*server.server_address, timeout=5)
    try:
        conn.request("GET", f"/api/projected/{board}/latest?limit=1")
        r = conn.getresponse()
        assert r.status == 200
        body = json.loads(r.read())
        assert body["board"] == board
        assert len(body["rows"]) == 1
        assert body["rows"][0]["id"] == "r1"

        conn.request("GET", f"/api/projected/{board}/dates")
        r = conn.getresponse()
        assert r.status == 200
        dates = json.loads(r.read())
        assert dates["board"] == board
        assert dates["dates"]["2026-12-27"] == {"total": 2, "verified": 1, "inferred": 1}

        # Missing board -> 404
        conn.request("GET", "/api/projected/no-such-board/latest")
        r = conn.getresponse()
        assert r.status == 404
        r.read()

        conn.request("GET", "/api/projected/no-such-board/dates")
        r = conn.getresponse()
        assert r.status == 404
        r.read()

        # Corrupt projection -> 500
        (store / board / LATEST_FILENAME).write_text("not-json\n", encoding="utf-8")
        conn.request("GET", f"/api/projected/{board}/latest")
        r = conn.getresponse()
        assert r.status == 500
        r.read()

        (store / board / BY_DATE_DIR / BY_DATE_INDEX).write_text("{corrupt", encoding="utf-8")
        conn.request("GET", f"/api/projected/{board}/dates")
        r = conn.getresponse()
        assert r.status == 500
        r.read()
    finally:
        conn.close()
        server.shutdown()
        worker.join()


# -- 8. Public exports check ---------------------------------------------


def test_public_exports_include_all_phase2_symbols():
    expected = {
        "BodyStore",
        "BodyCorruptError",
        "OfflineMissError",
        "JobNeeds",
        "GrantPolicy",
        "GrantDeniedError",
        "check_job_grants",
        "PROJECTION_SCHEMA_VERSION",
        "SCHEMA_VERSION",
        "META_FILENAME",
        "LATEST_FILENAME",
        "BY_DATE_DIR",
        "BY_DATE_INDEX",
        "EpochFence",
        "ProjectionTransition",
        "OfflineReadView",
        "StaleTransitionError",
        "ProjectionCorruptError",
        "TelemetrySink",
        "JsonlTelemetrySink",
        "MemoryTelemetrySink",
    }
    assert expected.issubset(set(hot_crawler.__all__))
    for name in expected:
        assert hasattr(hot_crawler, name)
