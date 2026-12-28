"""Row contract for the hot crawler store.

Every board stores the same row shape, so one Parquet schema serves the whole
corpus. The first block is the shared document row; the second block carries
the engagement counters and market fields that only some sources provide.
Columns a source does not supply stay null instead of guessing a default.
"""

from __future__ import annotations

import pyarrow as pa

CORPUS_SCHEMA = pa.schema(
    [
        ("code", pa.string()),
        ("url", pa.string()),
        ("board", pa.string()),
        ("title", pa.string()),
        ("floor", pa.int32()),
        ("uid", pa.string()),
        ("author", pa.string()),
        ("created_at", pa.string()),
        ("text", pa.string()),
        ("n_img", pa.int32()),
        ("source", pa.string()),
    ]
)

HOT_SCHEMA = pa.schema(
    list(CORPUS_SCHEMA)
    + [
        ("likes", pa.int64()),
        ("comments", pa.int64()),
        ("shares", pa.int64()),
        ("plays", pa.int64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("amount", pa.float64()),
        ("hold_num", pa.int64()),
        ("ratio", pa.float64()),
        ("change", pa.string()),
        ("kind", pa.string()),
        ("source_at", pa.string()),
        # Public-dataset boards (datasets.py); OpenCLI jobs leave these null.
        ("total_tokens", pa.int64()),
        ("input_price", pa.float64()),
        ("output_price", pa.float64()),
        ("cached_price", pa.float64()),
        ("context_window", pa.int64()),
        # True when created_at fell back to date_hint or date_in_url.
        ("timestamp_inferred", pa.bool_()),
    ]
)
