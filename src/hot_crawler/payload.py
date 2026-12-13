"""Read OpenCLI payloads.

The adapter's answer is untrusted data: it can be a bare list, an object with
a list inside it, or something malformed. The payload is parsed into a list
of records here, and everything downstream works with that list.
"""

from __future__ import annotations

from .records import pick_value, split_path


def extract_records(payload, path: str = "data") -> list[dict]:
    """Accept a bare list or the job's configured list, never a malformed empty."""
    records = pick_value(payload, split_path(path)) if isinstance(payload, dict) else payload
    if not isinstance(records, list) or any(not isinstance(item, dict) for item in records):
        raise ValueError(f"opencli expected a list of objects at {path!r}")
    return records
