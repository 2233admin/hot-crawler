"""Job definitions: the crawler contract lives in a JSON file.

A job is one OpenCLI invocation plus a field map that turns its JSON records
into rows. The file is parsed into `Job` values at the boundary, so everything
downstream works with validated fields instead of raw dictionaries.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Literal

from .grants import JobNeeds

JobKind = Literal["market", "post", "snapshot"]
Market = Literal["china", "global", "unscoped"]

JOB_KINDS: tuple[str, ...] = ("market", "post", "snapshot")
MARKETS: tuple[str, ...] = ("china", "global", "unscoped")
DATE_POLICIES: tuple[str, ...] = ("now", "source")
DEFAULT_TIMEOUT = 180
TIMEZONE_PATTERN = re.compile(r"^(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$")


class JobConfigError(ValueError):
    """The job file cannot be used as written."""


@dataclass(frozen=True)
class Job:
    """One OpenCLI command and how its records become rows."""

    id: str
    argv: list[str]
    board: str
    records: str = "data"
    fields: dict = field(default_factory=dict)
    key: str | list[str] = "title"
    date: str = "now"
    timeout: int = DEFAULT_TIMEOUT
    keywords: list[str] = field(default_factory=list)
    date_in_url: bool = False
    kind: JobKind = "snapshot"
    market: Market = "unscoped"
    timezone: str = ""
    needs: JobNeeds = field(default_factory=JobNeeds)

    def __post_init__(self) -> None:
        if not self.id:
            raise JobConfigError("job id must not be empty")
        if not self.board:
            raise JobConfigError(f"{self.id}: board must not be empty")
        if not self.argv or not all(isinstance(part, str) for part in self.argv):
            raise JobConfigError(f"{self.id}: argv must be a non-empty list of strings")
        if self.kind not in JOB_KINDS:
            raise JobConfigError(
                f"{self.id}: unknown kind {self.kind!r}; use one of {JOB_KINDS}"
            )
        if self.market not in MARKETS:
            raise JobConfigError(
                f"{self.id}: unknown market {self.market!r}; use one of {MARKETS}"
            )
        if self.date not in DATE_POLICIES:
            raise JobConfigError(
                f"{self.id}: unknown date policy {self.date!r}; use one of {DATE_POLICIES}"
            )
        if not isinstance(self.timeout, int) or self.timeout <= 0:
            raise JobConfigError(f"{self.id}: timeout must be a positive integer")
        if not isinstance(self.key, str) and not (
            isinstance(self.key, list)
            and self.key
            and all(isinstance(part, str) for part in self.key)
        ):
            raise JobConfigError(
                f"{self.id}: key must be a field name or a non-empty list of field names"
            )
        if not isinstance(self.timezone, str):
            raise JobConfigError(f"{self.id}: timezone must be a string")
        if self.timezone and (not TIMEZONE_PATTERN.fullmatch(self.timezone) or self.timezone == "-00:00"):
            raise JobConfigError(
                f"{self.id}: invalid timezone {self.timezone!r}; "
                "use 'Z' or '+HH:MM'/'-HH:MM'"
            )
        try:
            normalized_needs = JobNeeds.from_mapping(self.needs)
        except ValueError as exc:
            raise JobConfigError(f"{self.id}: {exc}") from exc
        object.__setattr__(self, "needs", normalized_needs)

    @property
    def command(self) -> list[str]:
        """Alias for `argv` used by capability grant checks."""
        return self.argv

    @property
    def uses_keywords(self) -> bool:
        return bool(self.keywords)


def _job_from_mapping(item: dict, index: int) -> Job:
    if not isinstance(item, dict):
        raise JobConfigError(f"job #{index}: expected an object")
    identifier = item.get("id")
    if not isinstance(identifier, str):
        raise JobConfigError(f"job #{index}: id must be a string")
    raw_timezone = item.get("timezone", "")
    try:
        needs = JobNeeds.from_mapping(item.get("needs"))
        return Job(
            id=identifier,
            argv=list(item["argv"]),
            board=item["board"],
            records=item.get("records", "data"),
            fields=dict(item.get("fields", {})),
            key=item.get("key", "title"),
            date=item.get("date", "now"),
            timeout=int(item.get("timeout") or DEFAULT_TIMEOUT),
            keywords=list(item.get("keywords") or []),
            date_in_url=bool(item.get("date_in_url", False)),
            kind=item.get("kind", "snapshot"),
            market=item.get("market", "unscoped"),
            timezone="" if raw_timezone is None else raw_timezone,
            needs=needs,
        )
    except KeyError as exc:
        raise JobConfigError(
            f"{identifier}: missing required field {exc.args[0]!r}"
        ) from exc
    except (TypeError, ValueError) as exc:
        raise JobConfigError(f"{identifier}: {exc}") from exc


def load_jobs(path: Path) -> list[Job]:
    """Read and validate the job definitions."""
    path = Path(path)
    if not path.exists():
        return []
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("jobs", []), list):
        raise JobConfigError(f"{path}: expected an object with a 'jobs' list")
    return [_job_from_mapping(item, index) for index, item in enumerate(payload["jobs"])]


def load_job_layers(*paths: Path) -> list[Job]:
    """Compose jobs across ordered config layers, rejecting id or board collisions.

    Missing layer files are skipped (matching `load_jobs`), so an optional
    downstream overlay file can be layered after the packaged base config.
    """
    composed: list[Job] = []
    seen_ids: dict[str, Path] = {}
    seen_boards: dict[str, tuple[str, Path]] = {}
    for raw_path in paths:
        layer_path = Path(raw_path)
        for job in load_jobs(layer_path):
            if job.id in seen_ids:
                raise JobConfigError(
                    f"duplicate job id {job.id!r} in {layer_path} "
                    f"(already defined in {seen_ids[job.id]})"
                )
            if job.board in seen_boards:
                prev_id, prev_path = seen_boards[job.board]
                raise JobConfigError(
                    f"duplicate board {job.board!r} for job {job.id!r} in {layer_path} "
                    f"(already mounted by {prev_id!r} in {prev_path})"
                )
            seen_ids[job.id] = layer_path
            seen_boards[job.board] = (job.id, layer_path)
            composed.append(job)
    return composed


def _serialize_job(job: Job) -> dict:
    raw = asdict(job)
    raw.pop("needs", None)
    data = {
        key: value
        for key, value in raw.items()
        if value not in (None, [], {}, "") or key in {"id", "argv", "board"}
    }
    if not job.needs.is_default:
        data["needs"] = job.needs.to_dict()
    return data


def write_jobs(jobs: list[Job], path: Path) -> None:
    """Write the job definitions back."""
    payload = {"jobs": [_serialize_job(job) for job in jobs]}
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    temporary.replace(path)
