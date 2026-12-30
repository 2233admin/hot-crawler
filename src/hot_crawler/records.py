"""Turn OpenCLI records into corpus rows.

Everything here is a pure function over the records and the job definition.
The job's field map is split into paths once per run, so a field is looked up
by walking a prepared list instead of re-splitting a string for every record.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime
from math import isfinite

from .jobs import Job

NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
GROUPED = re.compile(r"[+-]?[0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?")
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:[ T][0-9]{2}:[0-9]{2}"
    r"(?::[0-9]{2}(?:\.[0-9]+)?)?(?:Z|[+-][0-9]{2}:[0-9]{2})?)?"
)
DATE_IN_URL = re.compile(r"/(20\d\d)-(\d\d)-(\d\d)/")


def split_path(source: str | None) -> tuple[str, ...]:
    """Split a dotted field path once."""
    if not source:
        return ()
    return tuple(source.split("."))


def pick_value(record: dict, path: tuple[str, ...]) -> object:
    """Read a field without converting null or zero to text."""
    if not path:
        return None
    value: object = record
    for part in path:
        if isinstance(value, dict):
            value = value.get(part)
        else:
            return None
    return value


def pick(record: dict, path: tuple[str, ...]) -> str:
    value = pick_value(record, path)
    return "" if value is None else str(value).strip()


def parse_number(text: str) -> float | None:
    """Parse a plain number, including the grouped form some adapters emit."""
    if GROUPED.fullmatch(text):
        text = text.replace(",", "")
    if not NUMBER.fullmatch(text):
        return None
    number = float(text)
    return number if isfinite(number) else None


def pick_count(record: dict, path: tuple[str, ...]) -> int | None:
    """Read a nonnegative counter, including the 万 and 亿 forms."""
    text = pick(record, path)
    multiplier = {"万": 10_000, "亿": 100_000_000}.get(text[-1:], 1)
    number = parse_number(text if multiplier == 1 else text[:-1].rstrip())
    if number is None or not 0 <= number * multiplier < 2**63:
        return None
    return int(number * multiplier)


def pick_number(record: dict, path: tuple[str, ...]) -> float | None:
    return parse_number(pick(record, path))


def normalize_date(value: str) -> str:
    """Normalize a complete timestamp, never a valid-looking prefix."""
    text = value.strip().replace("/", "-")
    if not TIMESTAMP.fullmatch(text):
        return ""
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).strftime(
            "%Y-%m-%d %H:%M"
        )
    except ValueError:
        return ""


@dataclass(frozen=True)
class FieldMap:
    """The job's field map with every path prepared for lookup."""

    title: tuple[str, ...]
    text: tuple[str, ...]
    url: tuple[str, ...]
    date: tuple[str, ...]
    date_hint: tuple[str, ...]
    uid: tuple[str, ...]
    author: tuple[str, ...]
    likes: tuple[str, ...]
    comments: tuple[str, ...]
    shares: tuple[str, ...]
    plays: tuple[str, ...]
    close: tuple[str, ...]
    volume: tuple[str, ...]
    amount: tuple[str, ...]
    hold_num: tuple[str, ...]
    ratio: tuple[str, ...]
    change: tuple[str, ...]

    @classmethod
    def of(cls, fields: dict) -> "FieldMap":
        return cls(
            **{name: split_path(fields.get(name)) for name in cls.__dataclass_fields__}
        )


def _key_parts(record: dict, job: Job, source_at: str) -> list[str] | None:
    """The identity parts of a record, or None when they are incomplete."""
    if isinstance(job.key, list):
        parts = [pick(record, split_path(path)) for path in job.key]
        if not source_at or not parts or not all(parts):
            return None
        return [source_at[:10], *parts]
    return None


def build_rows(
    records: list[dict], job: Job, scope: str = "", fields: FieldMap | None = None
) -> list[dict]:
    """Turn OpenCLI records into corpus rows."""
    prepared = fields or FieldMap.of(job.fields)
    captured = datetime.now().strftime("%Y-%m-%d %H:%M")
    prefix = f"{job.board}|{scope}|"
    rows: list[dict] = []
    for record in records:
        title = pick(record, prepared.title)
        text = pick(record, prepared.text)
        url = pick(record, prepared.url)
        source_at = normalize_date(pick(record, prepared.date))
        created = captured if job.date == "now" else source_at
        timestamp_inferred = False
        if not created:
            hinted = normalize_date(pick(record, prepared.date_hint))
            if hinted:
                created = hinted
                timestamp_inferred = True
        close = pick_number(record, prepared.close)
        raw_volume = pick(record, prepared.volume)
        volume = parse_number(raw_volume)
        legacy: dict[str, str] = {}
        if job.kind == "market":
            if (
                not source_at
                or close is None
                or close <= 0
                or (raw_volume and (volume is None or volume < 0))
            ):
                continue
            key = source_at[:10]
            created = source_at
            timestamp_inferred = False
            title = title or key
        else:
            if job.date != "now" and not created and job.date_in_url:
                match = DATE_IN_URL.search(url)
                if match:
                    inferred_date = normalize_date("-".join(match.groups()))[:10]
                    if inferred_date:
                        created = inferred_date
                        timestamp_inferred = True
            if not title and not text:
                continue
            parts = _key_parts(record, job, source_at)
            if parts is not None:
                key = json.dumps(parts, ensure_ascii=False)
                detail = job.key[1:]
                # Only retire an exact legacy identity; not every old row can be matched.
                if not detail or detail == [job.fields.get("text")]:
                    legacy["_legacy_code"] = hashlib.sha1(
                        (prefix + parts[1]).encode("utf-8")
                    ).hexdigest()[:12]
                    if detail:
                        legacy["_legacy_text"] = text
            elif isinstance(job.key, list):
                continue
            else:
                key = pick(record, split_path(job.key)) or title or text
        digest = hashlib.sha1((prefix + key).encode("utf-8")).hexdigest()[:12]
        rows.append(
            {
                "code": digest,
                "url": url,
                "board": job.board,
                "title": title or text[:80],
                "floor": 1,
                "uid": pick(record, prepared.uid),
                "author": pick(record, prepared.author),
                "created_at": created,
                "text": text,
                "n_img": 0,
                "source": job.argv[0] if job.argv else "opencli",
                "likes": pick_count(record, prepared.likes),
                "comments": pick_count(record, prepared.comments),
                "shares": pick_count(record, prepared.shares),
                "plays": pick_count(record, prepared.plays),
                "close": close,
                "volume": volume,
                "amount": pick_number(record, prepared.amount),
                "hold_num": pick_count(record, prepared.hold_num),
                "ratio": pick_number(record, prepared.ratio),
                "change": pick(record, prepared.change),
                "kind": job.kind,
                "source_at": source_at or None,
                "timestamp_inferred": timestamp_inferred,
                **legacy,
            }
        )
    return rows
