"""Declarative job `needs` vs host `GrantPolicy` boundary.

A job declares what capabilities it requires (`auth`, `allowed_domains`,
`listing_mode`). A host enforces what it is willing to grant via `GrantPolicy`
before any transport invocation or store write takes place.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .jobs import Job

AUTH_MODES: tuple[str, ...] = ("none", "session")
LISTING_MODES: tuple[str, ...] = ("partial", "exhaustive")
_NEEDS_KEYS: frozenset[str] = frozenset({"auth", "allowed_domains", "listing_mode"})


@dataclass(frozen=True)
class JobNeeds:
    """Declarative capability requirements for a job."""

    auth: str = "none"
    allowed_domains: tuple[str, ...] = ()
    listing_mode: str = "partial"

    def __post_init__(self) -> None:
        if self.auth not in AUTH_MODES:
            raise ValueError(
                f"unknown auth mode {self.auth!r}; use one of {AUTH_MODES}"
            )
        if self.listing_mode not in LISTING_MODES:
            raise ValueError(
                f"unknown listing_mode {self.listing_mode!r}; use one of {LISTING_MODES}"
            )
        if isinstance(self.allowed_domains, str) or not isinstance(
            self.allowed_domains, (tuple, list)
        ):
            raise ValueError("allowed_domains must be a tuple or list of strings")
        normalized: list[str] = []
        for domain in self.allowed_domains:
            if not isinstance(domain, str) or not domain.strip():
                raise ValueError("allowed_domains entries must be non-empty strings")
            normalized.append(domain.strip())
        object.__setattr__(self, "allowed_domains", tuple(normalized))

    @property
    def is_default(self) -> bool:
        return (
            self.auth == "none"
            and self.allowed_domains == ()
            and self.listing_mode == "partial"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "auth": self.auth,
            "allowed_domains": list(self.allowed_domains),
            "listing_mode": self.listing_mode,
        }

    @classmethod
    def from_mapping(cls, raw: dict[str, Any] | JobNeeds | None) -> JobNeeds:
        if raw is None:
            return cls()
        if isinstance(raw, cls):
            return raw
        if not isinstance(raw, dict):
            raise ValueError("needs must be a mapping")
        unknown = sorted(set(raw.keys()) - _NEEDS_KEYS)
        if unknown:
            raise ValueError(f"unknown needs field(s): {unknown}")
        domains = raw.get("allowed_domains", ())
        if domains is None:
            domains = ()
        if isinstance(domains, str) or not isinstance(domains, (list, tuple)):
            raise ValueError("allowed_domains must be a list of strings")
        return cls(
            auth=raw.get("auth", "none"),
            allowed_domains=tuple(domains),
            listing_mode=raw.get("listing_mode", "partial"),
        )


@dataclass(frozen=True)
class GrantPolicy:
    """Host-side capability grant policy checked before job execution."""

    allow_session: bool = False
    allowed_domains: tuple[str, ...] | None = None
    allowed_commands: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.allow_session, bool):
            raise ValueError("allow_session must be a boolean")
        if self.allowed_domains is not None:
            if isinstance(self.allowed_domains, str) or not isinstance(
                self.allowed_domains, (tuple, list)
            ):
                raise ValueError("allowed_domains must be a tuple of strings or None")
            object.__setattr__(
                self,
                "allowed_domains",
                tuple(str(d).strip() for d in self.allowed_domains),
            )
        if self.allowed_commands is not None:
            if isinstance(self.allowed_commands, str) or not isinstance(
                self.allowed_commands, (tuple, list)
            ):
                raise ValueError("allowed_commands must be a tuple of strings or None")
            object.__setattr__(
                self,
                "allowed_commands",
                tuple(str(c).strip() for c in self.allowed_commands),
            )


class GrantDeniedError(PermissionError):
    """Raised when a job's declared needs or command exceed the host grant policy."""

    def __init__(
        self,
        job_id: str,
        reason: str,
        *,
        needed: Any,
        granted: Any,
    ) -> None:
        self.job_id = job_id
        self.reason = reason
        self.needed = needed
        self.granted = granted
        super().__init__(
            f"{job_id}: grant denied ({reason}): needed={needed!r}, granted={granted!r}"
        )


def check_job_grants(job: Job, policy: GrantPolicy) -> None:
    """Validate that `policy` grants every capability required by `job`."""
    if job.needs.auth == "session" and not policy.allow_session:
        raise GrantDeniedError(
            job_id=job.id,
            reason="session auth not granted",
            needed="session",
            granted=policy.allow_session,
        )

    if policy.allowed_domains is not None:
        granted_domains = {domain.lower() for domain in policy.allowed_domains}
        disallowed = tuple(
            domain
            for domain in job.needs.allowed_domains
            if domain.lower() not in granted_domains
        )
        if disallowed:
            raise GrantDeniedError(
                job_id=job.id,
                reason="domain not granted",
                needed=disallowed,
                granted=policy.allowed_domains,
            )

    if policy.allowed_commands is not None:
        cmd = job.command[0] if getattr(job, "command", None) else job.argv[0]
        if not any(
            cmd == prefix or cmd.startswith(prefix)
            for prefix in policy.allowed_commands
        ):
            raise GrantDeniedError(
                job_id=job.id,
                reason="command not granted",
                needed=cmd,
                granted=policy.allowed_commands,
            )
