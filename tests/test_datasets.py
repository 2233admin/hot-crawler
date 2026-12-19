"""Offline tests for the public-dataset boards (datasets.py)."""

from __future__ import annotations

import datetime

import pytest

from hot_crawler import datasets
from hot_crawler.cli import main
from hot_crawler.store import load_rows, save_rows

RANKINGS = [
    {"date": "2026-12-17", "model_permaslug": "deepseek/deepseek-v3.2", "total_tokens": "100"},
    {"date": "2026-12-17", "model_permaslug": "deepseek/deepseek-r1", "total_tokens": "50"},
    {"date": "2026-12-17", "model_permaslug": "openai/gpt-5", "total_tokens": "70"},
    {"date": "2026-12-17", "model_permaslug": "other", "total_tokens": "9"},
    {"date": "2026-12-18", "model_permaslug": "deepseek/deepseek-v3.2", "total_tokens": "200"},
]

PRICE_CSV = (
    "model_id,model,provider,date,event,input_per_mtok,output_per_mtok,"
    "cached_input_per_mtok,context_window,changes\n"
    "01ai-yi-large,Yi Large,01.AI,2026-06-29,snapshot,3.0,9.0,,32000,\n"
    "openai-gpt-5,GPT-5,OpenAI,2026-12-01,price_change,1.25,10.0,0.125,400000,"
    "input 1.50 -> 1.25\n"
)


def test_vendor_of():
    assert datasets.vendor_of("deepseek/deepseek-v3.2") == "deepseek"
    assert datasets.vendor_of("other") == "other"


def test_aggregate_tokens_sums_by_vendor_and_day():
    totals = datasets.aggregate_tokens(RANKINGS)
    assert totals[("2026-12-17", "deepseek")] == 150
    assert totals[("2026-12-17", "openai")] == 70
    assert totals[("2026-12-17", "other")] == 9
    assert totals[("2026-12-18", "deepseek")] == 200


def test_aggregate_tokens_rejects_malformed_row():
    with pytest.raises(ValueError):
        datasets.aggregate_tokens(
            [{"date": "2026-12-17", "model_permaslug": "openai/gpt-5", "total_tokens": "x"}]
        )


def test_token_rows_shape_and_stable_code():
    rows = datasets.token_rows(RANKINGS)
    assert len(rows) == 4
    by_title_day = {(row["title"], row["created_at"]): row for row in rows}
    row = by_title_day[("deepseek", "2026-12-17")]
    assert row["board"] == datasets.TOKEN_BOARD
    assert row["total_tokens"] == 150
    assert row["author"] == "OpenRouter"
    assert row["source_at"] == "2026-12-17"
    assert row["input_price"] is None
    assert datasets.token_rows(RANKINGS)[0]["code"] == rows[0]["code"]


def test_price_rows_parse_numbers_and_blanks():
    rows = datasets.price_rows(PRICE_CSV)
    assert len(rows) == 2
    first, second = rows
    assert first["board"] == datasets.PRICE_BOARD
    assert first["title"] == "Yi Large"
    assert first["author"] == "01.AI"
    assert first["input_price"] == 3.0
    assert first["output_price"] == 9.0
    assert first["cached_price"] is None
    assert first["context_window"] == 32000
    assert first["text"] == "snapshot"
    assert second["cached_price"] == 0.125
    assert second["context_window"] == 400000
    assert second["text"] == "input 1.50 -> 1.25"
    assert second["total_tokens"] is None


def test_default_window_ends_yesterday():
    start, end = datasets.default_window(30, today=datetime.date(2026, 12, 19))
    assert (start, end) == ("2026-11-19", "2026-12-18")


def test_fetch_rankings_without_key_raises(monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    with pytest.raises(datasets.MissingApiKey):
        datasets.fetch_rankings("2026-12-01", "2026-12-02")


def test_token_rows_roundtrip_through_store(tmp_path):
    save_rows(datasets.token_rows(RANKINGS), datasets.TOKEN_BOARD, tmp_path)
    stored = load_rows(datasets.TOKEN_BOARD, tmp_path)
    assert len(stored) == 4
    totals = {(row["title"], row["created_at"]): row["total_tokens"] for row in stored}
    assert totals[("deepseek", "2026-12-17")] == 150
    assert totals[("other", "2026-12-17")] == 9


def test_cli_fetch_prices_writes_board(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(datasets, "fetch_price_history", lambda **kw: PRICE_CSV)
    assert main(["fetch-prices", "--store", str(tmp_path)]) == 0
    assert "2 price rows" in capsys.readouterr().out
    stored = load_rows(datasets.PRICE_BOARD, tmp_path)
    assert len(stored) == 2


def test_cli_fetch_tokens_without_key_fails_cleanly(monkeypatch, tmp_path, capsys):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    assert main(["fetch-tokens", "--store", str(tmp_path)]) == 2
    assert "OPENROUTER_API_KEY" in capsys.readouterr().err
