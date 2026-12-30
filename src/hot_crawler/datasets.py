"""Public dataset boards: OpenRouter token rankings and LLM price history.

Two sources that are plain HTTP, not OpenCLI commands, so they do not fit
the job contract in ``jobs.py``. Each fetcher returns plain rows in the
store's shape and the caller persists them with ``store.save_rows``.

Token usage
    ``GET https://openrouter.ai/api/v1/datasets/rankings-daily`` returns,
    per UTC day, the top 50 public models by token usage plus one
    aggregated ``other`` row. ``total_tokens`` is
    ``prompt_tokens + completion_tokens``. The endpoint needs any valid
    OpenRouter API key in the ``OPENROUTER_API_KEY`` environment variable.
    Vendor is the part before ``/`` in ``model_permaslug``; ``other`` stays
    its own bucket. Tokenizers differ per provider, so token counts are
    not directly comparable across vendors, and ``other`` is a coarse
    magnitude only.

Prices
    ``modelpricewatch/llm-token-price-history`` on Hugging Face: daily
    snapshots of input/output/cached-input prices per 1M tokens and
    context windows. Licensed CC BY 4.0; attribution: modelpricewatch
    LLM Token Price History dataset (Hugging Face).

Both boards write complete rows (every schema column present) so old
readers see nulls for the columns the OpenCLI jobs never fill.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

from .records import parse_number

RANKINGS_URL = "https://openrouter.ai/api/v1/datasets/rankings-daily"
PRICE_HISTORY_URL = (
    "https://huggingface.co/datasets/modelpricewatch/llm-token-price-history"
    "/resolve/main/price_history.csv"
)
TOKEN_BOARD = "openrouter-rankings"
PRICE_BOARD = "llm-prices"
PRICE_SOURCE = "modelpricewatch/llm-token-price-history (CC BY 4.0)"
TOKEN_SOURCE = "openrouter-rankings-daily"


class MissingApiKey(RuntimeError):
    """OPENROUTER_API_KEY is not set, so the rankings API cannot be called."""


def _code(board: str, key: str) -> str:
    return hashlib.sha1(f"{board}||{key}".encode("utf-8")).hexdigest()[:12]


def _base_row(board: str, source: str, key: str) -> dict:
    return {
        "code": _code(board, key),
        "url": "",
        "board": board,
        "title": "",
        "floor": 1,
        "uid": "",
        "author": "",
        "created_at": "",
        "text": "",
        "n_img": 0,
        "source": source,
        "likes": None,
        "comments": None,
        "shares": None,
        "plays": None,
        "close": None,
        "volume": None,
        "amount": None,
        "hold_num": None,
        "ratio": None,
        "change": None,
        "kind": "snapshot",
        "source_at": None,
        "total_tokens": None,
        "input_price": None,
        "output_price": None,
        "cached_price": None,
        "context_window": None,
        "timestamp_inferred": False,
    }


def vendor_of(model_permaslug: str) -> str:
    """Vendor bucket of a rankings row: the slug prefix before ``/``."""
    return model_permaslug.split("/", 1)[0]


def aggregate_tokens(rows: list[dict]) -> dict[tuple[str, str], int]:
    """Sum ranking rows into (date, vendor) token totals."""
    totals: dict[tuple[str, str], int] = {}
    for row in rows:
        day = str(row.get("date") or "")
        slug = str(row.get("model_permaslug") or "")
        raw = str(row.get("total_tokens") or "")
        number = parse_number(raw)
        if not day or not slug or number is None:
            raise ValueError(f"malformed rankings row: {row!r}")
        key = (day, vendor_of(slug))
        totals[key] = totals.get(key, 0) + int(number)
    return totals


def token_rows(rows: list[dict]) -> list[dict]:
    """Rankings payload rows as store rows, one per (date, vendor)."""
    out = []
    for (day, vendor), total in sorted(aggregate_tokens(rows).items()):
        item = _base_row(TOKEN_BOARD, TOKEN_SOURCE, f"{day}|{vendor}")
        item.update(
            title=vendor,
            uid=vendor,
            author="OpenRouter",
            created_at=day,
            text=f"{total} tokens (prompt+completion; daily top-50 plus other)",
            source_at=day,
            total_tokens=total,
        )
        out.append(item)
    return out


def _float_or_none(text: str | None) -> float | None:
    return parse_number((text or "").strip())


def price_rows(csv_text: str) -> list[dict]:
    """Price-history CSV text as store rows, one per (date, model)."""
    out = []
    for record in csv.DictReader(io.StringIO(csv_text)):
        day = (record.get("date") or "").strip()
        model_id = (record.get("model_id") or "").strip()
        if not day or not model_id:
            continue
        context = _float_or_none(record.get("context_window"))
        item = _base_row(PRICE_BOARD, PRICE_SOURCE, f"{day}|{model_id}")
        item.update(
            title=(record.get("model") or "").strip() or model_id,
            uid=model_id,
            author=(record.get("provider") or "").strip(),
            created_at=day,
            text=(record.get("changes") or "").strip()
            or (record.get("event") or "").strip(),
            source_at=day,
            input_price=_float_or_none(record.get("input_per_mtok")),
            output_price=_float_or_none(record.get("output_per_mtok")),
            cached_price=_float_or_none(record.get("cached_input_per_mtok")),
            context_window=int(context) if context is not None else None,
        )
        out.append(item)
    return out


def default_window(days: int = 30, today: date | None = None) -> tuple[str, str]:
    """(start, end) ISO dates ending at the last completed UTC day."""
    if days < 1:
        raise ValueError("days must be at least 1")
    end_day = (today or datetime.now(timezone.utc).date()) - timedelta(days=1)
    start_day = end_day - timedelta(days=days - 1)
    return start_day.isoformat(), end_day.isoformat()


def fetch_rankings(
    start: str | None = None,
    end: str | None = None,
    *,
    days: int = 30,
    api_key: str | None = None,
    timeout: float = 60,
) -> list[dict]:
    """Fetch rankings-daily rows. Raises MissingApiKey without a key."""
    key = (
        api_key if api_key is not None else os.environ.get("OPENROUTER_API_KEY", "")
    ).strip()
    if not key:
        raise MissingApiKey(
            "OPENROUTER_API_KEY is not set; the rankings API needs any valid "
            "OpenRouter API key in the environment"
        )
    if not start or not end:
        start, end = default_window(days)
    query = urllib.parse.urlencode({"start_date": start, "end_date": end})
    request = urllib.request.Request(
        f"{RANKINGS_URL}?{query}",
        headers={"Authorization": f"Bearer {key}", "Accept": "application/json"},
        method="GET",
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = json.loads(response.read().decode("utf-8"))
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError(f"rankings response has no data list: {str(payload)[:200]!r}")
    return rows


def fetch_price_history(url: str = PRICE_HISTORY_URL, timeout: float = 120) -> str:
    """Fetch the full price-history CSV (public, no key)."""
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return response.read().decode("utf-8")
