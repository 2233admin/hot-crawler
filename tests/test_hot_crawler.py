"""Behavior tests for the hot crawler.

Every test replaces the transport, so the suite runs offline, without
OpenCLI, a browser or network access.
"""

from __future__ import annotations

import json
import multiprocessing
import os
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest

from hot_crawler.dashboard import Dashboard, make_handler
from hot_crawler.jobs import Job, JobConfigError, load_jobs, write_jobs
from hot_crawler.records import build_rows, normalize_date, parse_number
from hot_crawler.runner import Runner
from hot_crawler.store import load_rows, save_rows
from hot_crawler.transport import OpenCliError, OpenCliRunner

CONFIG = Path(__file__).resolve().parent.parent / "crawlers.json"


class FakeTransport:
    """Stands in for OpenCLI: returns canned payloads and records the calls."""

    def __init__(self, payloads: dict[str, object] | None = None, default=None) -> None:
        self.payloads = payloads or {}
        self.default = default if default is not None else {"ok": True, "data": []}
        self.calls: list[list[str]] = []

    def payload(self, argv: list[str], timeout: float | None = None):
        self.calls.append(argv)
        if argv[0] in self.payloads:
            value = self.payloads[argv[0]]
            if callable(value):
                value = value(argv)
            return value
        for name, value in self.payloads.items():
            if name in argv:
                return value
        if callable(self.default):
            return self.default(argv)
        return self.default


def write_config(path: Path, jobs: list[dict]) -> None:
    path.write_text(json.dumps({"jobs": jobs}, ensure_ascii=False), encoding="utf-8")


# -- job definitions ---------------------------------------------------


def test_load_jobs_reads_the_shipped_config():
    jobs = load_jobs(CONFIG)
    assert jobs
    identifiers = [job.id for job in jobs]
    assert len(identifiers) == len(set(identifiers)), "job ids must be unique"
    for job in jobs:
        assert job.market in {"china", "global", "unscoped"}
        assert job.kind in {"market", "post", "snapshot"}


def test_load_jobs_rejects_an_unknown_kind(tmp_path):
    path = tmp_path / "crawlers.json"
    write_config(path, [{"id": "x", "argv": ["a"], "board": "b", "kind": "mystery"}])
    with pytest.raises(JobConfigError, match="unknown kind"):
        load_jobs(path)


def test_load_jobs_rejects_an_unknown_market(tmp_path):
    path = tmp_path / "crawlers.json"
    write_config(path, [{"id": "x", "argv": ["a"], "board": "b", "market": "moon"}])
    with pytest.raises(JobConfigError, match="unknown market"):
        load_jobs(path)


def test_load_jobs_rejects_a_missing_field(tmp_path):
    path = tmp_path / "crawlers.json"
    write_config(path, [{"id": "x", "argv": ["a"]}])
    with pytest.raises(JobConfigError, match="board"):
        load_jobs(path)


def test_load_jobs_of_missing_file_is_empty(tmp_path):
    assert load_jobs(tmp_path / "nope.json") == []


def test_write_jobs_round_trips(tmp_path):
    path = tmp_path / "crawlers.json"
    job = Job(
        id="wire",
        argv=["eastmoney", "kuaixun"],
        board="cn-wire",
        fields={"title": "title"},
        key="title",
        date="source",
        market="china",
    )
    write_jobs([job], path)
    assert load_jobs(path) == [job]


# -- record mapping ----------------------------------------------------


def test_normalize_date_accepts_the_shapes_opencli_returns():
    assert normalize_date("2026-11-29 19:50:30") == "2026-11-29 19:50"
    assert normalize_date("2026-11-29") == "2026-11-29 00:00"
    assert normalize_date("2026/11/29 08:00:00") == "2026-11-29 08:00"
    assert normalize_date("not a date") == ""


def test_parse_number_refuses_garbage():
    assert parse_number("1,234") == 1234
    assert parse_number("2.01e2") == 201
    assert parse_number("price 7") is None
    assert parse_number("3,4") is None


def test_build_rows_maps_fields_and_makes_a_stable_code():
    job = Job(
        id="wire",
        argv=["eastmoney", "kuaixun"],
        board="cn-wire",
        fields={"title": "title", "text": "summary", "date": "time"},
        key="title",
        date="source",
    )
    records = [
        {"title": "市场消息", "summary": "正文内容", "time": "2026-11-29 19:50:30"}
    ]
    rows = build_rows(records, job)
    assert rows[0]["board"] == "cn-wire"
    assert rows[0]["title"] == "市场消息"
    assert rows[0]["text"] == "正文内容"
    assert rows[0]["created_at"] == "2026-11-29 19:50"
    assert rows[0]["code"] == build_rows(records, job)[0]["code"]
    assert len(rows[0]["code"]) == 12


def test_build_rows_skips_records_without_title_or_text():
    job = Job(id="wire", argv=["x"], board="b", fields={"title": "title"}, key="title")
    assert build_rows([{"other": 1}], job) == []


def test_build_rows_keeps_a_row_undated_when_the_source_date_is_unreadable():
    job = Job(
        id="wire",
        argv=["x"],
        board="b",
        fields={"title": "title", "date": "time"},
        key="title",
        date="source",
    )
    assert build_rows([{"title": "消息", "time": "昨天"}], job)[0]["created_at"] == ""


# -- store -------------------------------------------------------------


def test_save_rows_keeps_one_copy_per_document(tmp_path):
    rows = [
        {
            "code": "a1",
            "url": "",
            "board": "b",
            "title": "t",
            "floor": 1,
            "uid": "",
            "author": "",
            "created_at": "2026-11-27 10:00",
            "text": "x",
            "n_img": 0,
            "source": "s",
        },
        {
            "code": "a1",
            "url": "",
            "board": "b",
            "title": "t2",
            "floor": 1,
            "uid": "",
            "author": "",
            "created_at": "2026-11-27 10:05",
            "text": "y",
            "n_img": 0,
            "source": "s",
        },
    ]
    save_rows(rows, "b", tmp_path)
    stored = load_rows("b", tmp_path)
    assert len(stored) == 1
    assert stored[0]["title"] == "t2"


def test_save_rows_publishes_nothing_without_rows(tmp_path):
    target = save_rows([], "b", tmp_path)
    assert not target.exists()


def test_publication_failure_leaves_old_parquet(monkeypatch, tmp_path):
    target = save_rows(
        [{"code": "old", "board": "b", "created_at": "2026-11-27"}], "b", tmp_path
    )
    old = target.read_bytes()

    def refused(*_):
        raise PermissionError("publication refused")

    monkeypatch.setattr(type(target), "replace", refused)
    with pytest.raises(PermissionError):
        save_rows(
            [{"code": "new", "board": "b", "created_at": "2026-11-28"}], "b", tmp_path
        )
    assert target.read_bytes() == old
    assert not list(target.parent.glob("*.tmp"))


def _write_in_process(store, code, ready, entered, release=None):
    import hot_crawler.store as store_module

    actual_write = store_module.pq.write_table

    def tracked_write(*args, **kwargs):
        entered.set()
        if release is not None and not release.wait(20):
            raise TimeoutError("test never released writer")
        actual_write(*args, **kwargs)

    store_module.pq.write_table = tracked_write
    ready.set()
    save_rows([{"code": code, "board": "b", "created_at": "2026-11-27"}], "b", store)


def test_same_board_writers_serialize_but_other_boards_do_not(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    ready, first_writing, second_ready, second_writing, release = (
        ctx.Event() for _ in range(5)
    )
    save_rows(
        [{"code": "base", "board": "b", "created_at": "2026-11-25"}], "b", tmp_path
    )
    a = ctx.Process(
        target=_write_in_process, args=(tmp_path, "a", ready, first_writing, release)
    )
    b = ctx.Process(
        target=_write_in_process, args=(tmp_path, "b", second_ready, second_writing)
    )
    a.start()
    try:
        assert first_writing.wait(15)
        b.start()
        assert second_ready.wait(15)
        assert not second_writing.wait(2), (
            "second writer entered before the first published"
        )
        save_rows(
            [{"code": "other", "board": "other", "created_at": "2026-11-27"}],
            "other",
            tmp_path,
        )
    finally:
        release.set()
        for process in (a, b):
            if process.pid is not None:
                process.join(15)
                if process.is_alive():
                    process.terminate()
                    process.join()
    assert a.exitcode == b.exitcode == 0
    assert {row["code"] for row in load_rows("b", tmp_path)} == {"base", "a", "b"}
    assert [row["code"] for row in load_rows("other", tmp_path)] == ["other"]


def test_market_correction_keeps_a_known_volume_but_an_explicit_zero_replaces_it(
    tmp_path,
):
    job = Job(
        id="bars",
        argv=["eastmoney", "kline"],
        board="cn-bars",
        kind="market",
        fields={"title": "date", "date": "date", "close": "close", "volume": "volume"},
        key="date",
        date="source",
    )
    transport = FakeTransport(
        default={
            "ok": True,
            "data": [{"date": "2026-11-27", "close": 210, "volume": 6000}],
        }
    )
    runner = Runner(transport=transport)
    runner.run_job(job, tmp_path)
    transport.default = {"ok": True, "data": [{"date": "2026-11-27", "close": 211}]}
    runner.run_job(job, tmp_path)
    assert [(r["close"], r["volume"]) for r in load_rows(job.board, tmp_path)] == [
        (211, 6000)
    ]
    transport.default = {
        "ok": True,
        "data": [{"date": "2026-11-27", "close": 212, "volume": 0}],
    }
    runner.run_job(job, tmp_path)
    assert [(r["close"], r["volume"]) for r in load_rows(job.board, tmp_path)] == [
        (212, 0)
    ]


def test_market_job_rejects_an_empty_answer(tmp_path):
    job = Job(
        id="bars",
        argv=["eastmoney", "kline"],
        board="cn-bars",
        kind="market",
        fields={"title": "date", "date": "date", "close": "close"},
        key="date",
        date="source",
    )
    runner = Runner(transport=FakeTransport(default={"ok": True, "data": []}))
    result = runner.run_job(job, tmp_path)
    assert result.status == "failed"
    assert "MissingMarketData" in result.errors[""]


# -- runner ------------------------------------------------------------


def test_run_job_expands_a_word_list_and_records_the_word_on_every_row(tmp_path):
    transport = FakeTransport(
        default={"ok": True, "data": [{"title": "笔记", "url": "http://x/1"}]}
    )
    job = Job(
        id="s",
        argv=["search", "{keyword}"],
        board="b",
        fields={"title": "title", "url": "url"},
        key="url",
        keywords=["白银", "黄金"],
    )
    result = Runner(transport=transport).run_job(job, tmp_path)
    assert result.rows == 2
    assert result.as_dict()["rows_per_keyword"] == {"白银": 1, "黄金": 1}
    assert {row["uid"] for row in load_rows("b", tmp_path)} == {"白银", "黄金"}


def test_run_job_keeps_going_when_one_word_fails(tmp_path):
    def payload(argv):
        if "白银" in argv:
            raise OpenCliError("boom")
        return {"ok": True, "data": [{"title": "ok", "url": "http://x/1"}]}

    transport = FakeTransport(default=payload)
    job = Job(
        id="s",
        argv=["search", "{keyword}"],
        board="b",
        fields={"title": "title", "url": "url"},
        key="url",
        keywords=["白银", "黄金"],
    )
    result = Runner(transport=transport).run_job(job, tmp_path)
    assert result.rows == 1
    assert result.status == "partial"
    assert "boom" in result.errors["白银"]


def test_run_job_reports_rejected_records(tmp_path):
    transport = FakeTransport(
        default={
            "ok": True,
            "data": [{"title": "好", "url": "http://x/1"}, {"other": 1}],
        }
    )
    job = Job(
        id="s",
        argv=["search"],
        board="b",
        fields={"title": "title", "url": "url"},
        key="url",
    )
    result = Runner(transport=transport).run_job(job, tmp_path)
    assert result.status == "partial"
    assert result.rejected == {"": 1}


def test_render_argv_only_reads_the_calendar_for_trading_day_tokens():
    calls = []
    runner = Runner(
        transport=FakeTransport(), calendar=lambda: calls.append(1) or "2026-11-27"
    )
    job = Job(
        id="j",
        argv=[
            "eastmoney",
            "longhu",
            "--date",
            "{last_trading_day}",
            "--limit",
            "{today8}",
            "--word",
            "{keyword}",
        ],
        board="b",
    )
    assert runner.render_argv(job, "白银")[3] == "2026-11-27"
    assert runner.render_argv(replace(job, argv=["search", "{keyword}"]), "白银") == [
        "search",
        "白银",
    ]
    assert calls == [1]


def test_a_job_that_needs_a_trading_day_fails_without_a_calendar():
    runner = Runner(transport=FakeTransport())
    job = Job(
        id="j", argv=["eastmoney", "longhu", "--date", "{last_trading_day}"], board="b"
    )
    with pytest.raises(RuntimeError, match="trading calendar"):
        runner.render_argv(job)


def test_seats_limit_concurrent_calls(tmp_path):
    import threading

    active = 0
    peak = 0
    lock = threading.Lock()

    class SlowTransport:
        def payload(self, argv, timeout=None):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            threading.Event().wait(0.05)
            with lock:
                active -= 1
            return {"ok": True, "data": [{"title": "t", "url": "http://x/1"}]}

    job = Job(
        id="s",
        argv=["search", "{keyword}"],
        board="b",
        fields={"title": "title"},
        key="title",
        keywords=[f"w{index}" for index in range(8)],
    )
    Runner(transport=SlowTransport(), seats=2, keyword_workers=8).run_job(job, tmp_path)
    assert peak <= 2


def test_run_jobs_keeps_the_input_order(tmp_path):
    jobs = [
        Job(id="a", argv=["search"], board="a", fields={"title": "title"}, key="title"),
        Job(id="b", argv=["search"], board="b", fields={"title": "title"}, key="title"),
    ]
    transport = FakeTransport(default={"ok": True, "data": [{"title": "t"}]})
    results = Runner(transport=transport).run_jobs(jobs, tmp_path)
    assert [result.id for result in results] == ["a", "b"]


# -- transport ---------------------------------------------------------


def test_opencli_runner_reports_a_failing_command(monkeypatch):
    class Failed:
        returncode = 1
        stdout = b""
        stderr = b"boom"

    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: Failed())
    with pytest.raises(OpenCliError, match="exited 1"):
        OpenCliRunner().payload(["eastmoney", "kuaixun"])


def test_opencli_runner_reports_invalid_json(monkeypatch):
    class Broken:
        returncode = 0
        stdout = b"{not json"
        stderr = b""

    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: Broken())
    with pytest.raises(OpenCliError, match="invalid JSON"):
        OpenCliRunner().payload(["eastmoney", "kuaixun"])


# -- command line ------------------------------------------------------


def test_cli_list_prints_the_jobs(capsys):
    from hot_crawler.cli import main

    assert main(["--config", str(CONFIG), "list"]) == 0
    output = capsys.readouterr().out
    assert "eastmoney-kuaixun" in output
    assert "JOB" in output


def test_cli_run_reports_an_unknown_job(capsys):
    from hot_crawler.cli import main

    assert main(["--config", str(CONFIG), "run", "nope"]) == 2
    assert "未知作业" in capsys.readouterr().err


def test_cli_json_output_is_machine_readable(capsys):
    from hot_crawler.cli import main

    assert main(["--config", str(CONFIG), "--json", "list"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert isinstance(payload, list) and payload


@pytest.mark.skipif(os.name != "nt", reason="the fake opencli is a Windows batch file")
def test_the_opencli_path_can_be_given_explicitly(tmp_path):
    """A user with opencli outside PATH needs to point at it."""
    from hot_crawler.cli import main

    executable = tmp_path / "opencli.cmd"
    executable.write_text(
        '@echo off\r\necho {"ok":true,"data":[{"title":"t","code":"c1"}]}\r\n',
        encoding="utf-8",
    )
    config = tmp_path / "crawlers.json"
    write_config(
        config,
        [
            {
                "id": "a",
                "argv": ["mysite"],
                "board": "b",
                "fields": {"title": "title", "uid": "code"},
                "key": "code",
            }
        ],
    )
    store = tmp_path / "store"
    code = main(
        [
            "--config",
            str(config),
            "--store",
            str(store),
            "--opencli",
            str(executable),
            "run",
            "a",
        ]
    )
    assert code == 0
    rows = load_rows("b", store)
    assert len(rows) == 1
    assert rows[0]["title"] == "t"


def test_write_config_dry_run_leaves_the_file_alone(tmp_path, capsys):
    """--dry-run must not write; promising and not doing it is a lie."""
    from hot_crawler.cli import main

    config = tmp_path / "crawlers.json"
    write_config(config, [{"id": "a", "argv": ["x"], "board": "b"}])
    original = config.read_text(encoding="utf-8")

    assert main(["--config", str(config), "write-config", "--dry-run"]) == 0
    assert config.read_text(encoding="utf-8") == original
    assert "would write" in capsys.readouterr().out

    assert main(["--config", str(config), "write-config"]) == 0
    assert config.read_text(encoding="utf-8") != original


def test_the_package_main_module_uses_an_absolute_import():
    """The installed entry point runs __main__.py as a script.

    A relative import has no package context there, so it must be absolute.
    """
    import hot_crawler

    main_module = Path(hot_crawler.__file__).parent / "__main__.py"
    text = main_module.read_text(encoding="utf-8")
    assert "from hot_crawler.cli import main" in text
    assert "from .cli import" not in text


def test_global_flags_work_before_and_after_the_command(capsys):
    """A user writes `list --json` as often as `--json list`."""
    from hot_crawler.cli import main

    assert main(["--config", str(CONFIG), "--json", "list"]) == 0
    before = json.loads(capsys.readouterr().out)
    assert main(["--config", str(CONFIG), "list", "--json"]) == 0
    after = json.loads(capsys.readouterr().out)
    assert before == after
    assert before


def test_the_config_flag_works_after_the_command(capsys):
    from hot_crawler.cli import main

    assert main(["list", "--config", str(CONFIG)]) == 0
    assert "eastmoney-kuaixun" in capsys.readouterr().out


def test_run_all_with_no_jobs_fails_without_crashing(tmp_path, capsys):
    """An empty job list must exit, not raise ValueError from the pool."""
    from hot_crawler.cli import main

    empty = tmp_path / "crawlers.json"
    empty.write_text('{"jobs": []}', encoding="utf-8")
    code = main(["--config", str(empty), "--store", str(tmp_path / "store"), "run-all"])
    assert code == 1


# -- dashboard ---------------------------------------------------------


def test_dashboard_is_read_only(tmp_path):
    from http.client import HTTPConnection
    from http.server import ThreadingHTTPServer
    import threading

    write_config(
        tmp_path / "crawlers.json",
        [
            {
                "id": "a",
                "argv": ["x"],
                "board": "b",
                "fields": {"title": "title"},
                "key": "title",
            }
        ],
    )
    dashboard = Dashboard(tmp_path / "crawlers.json", tmp_path / "store")
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(dashboard))
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    conn = HTTPConnection(*server.server_address, timeout=5)
    try:
        conn.request("POST", "/api/run?id=a")
        response = conn.getresponse()
        assert response.status == 405
        assert "read-only" in json.loads(response.read())["error"]
        conn.request("GET", "/api/jobs")
        response = conn.getresponse()
        assert response.status == 200
        assert json.loads(response.read())["jobs"][0]["id"] == "a"
    finally:
        conn.close()
        server.shutdown()
        worker.join()


def test_dashboard_page_loads(tmp_path):
    from http.client import HTTPConnection
    from http.server import ThreadingHTTPServer
    import threading

    dashboard = Dashboard(tmp_path / "crawlers.json", tmp_path / "store")
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(dashboard))
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    conn = HTTPConnection(*server.server_address, timeout=5)
    try:
        conn.request("GET", "/")
        response = conn.getresponse()
        assert response.status == 200
        assert "只读看板" in response.read().decode("utf-8")
    finally:
        conn.close()
        server.shutdown()
        worker.join()
