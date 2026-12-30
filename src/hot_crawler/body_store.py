"""Content-addressed immutable raw body store.

Every captured upstream payload is persisted once under
``<root>/_bodies/<sha256[:2]>/<sha256>.json`` (or ``.bin`` for raw bytes).
Reads are strictly non-creating and non-repairing: missing hashes raise
``OfflineMissError`` and any digest mismatch or malformed JSON raises
``BodyCorruptError``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from pathlib import Path
from typing import Any

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
BODIES_DIRNAME = "_bodies"


class OfflineMissError(FileNotFoundError):
    """Requested body or projection artifact is absent in offline storage."""


class BodyCorruptError(ValueError):
    """Stored body bytes do not match their content digest or cannot be parsed."""


def canonical_json_bytes(payload: Any) -> bytes:
    """Serialize `payload` to deterministic compact UTF-8 JSON bytes."""
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


class BodyStore:
    """Write-once content-addressed store for raw payloads."""

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)
        self.bodies_dir = self.root / BODIES_DIRNAME

    @staticmethod
    def _normalize_hash(sha256: str) -> str | None:
        if not isinstance(sha256, str):
            return None
        normalized = sha256.strip().lower()
        if not _SHA256_RE.fullmatch(normalized):
            return None
        return normalized

    def _require_hash(self, sha256: str) -> str:
        normalized = self._normalize_hash(sha256)
        if normalized is None:
            raise OfflineMissError(f"body hash not found (invalid digest): {sha256!r}")
        return normalized

    def _target_path(self, digest: str, suffix: str) -> Path:
        return self.bodies_dir / digest[:2] / f"{digest}{suffix}"

    def _find_existing(self, digest: str, *, prefer: str = ".json") -> Path | None:
        suffixes = (".json", ".bin") if prefer == ".json" else (".bin", ".json")
        for suffix in suffixes:
            candidate = self._target_path(digest, suffix)
            if candidate.is_file():
                return candidate
        return None

    def _write_once(self, target: Path, raw: bytes) -> None:
        if target.is_file():
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.parent / f".{target.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        try:
            temp.write_bytes(raw)
            if target.is_file():
                return
            os.replace(temp, target)
        finally:
            temp.unlink(missing_ok=True)

    def put_bytes(self, raw: bytes) -> str:
        """Persist raw bytes once under `<root>/_bodies/<h[:2]>/<h>.bin`."""
        if not isinstance(raw, (bytes, bytearray)):
            raise TypeError(f"expected bytes, got {type(raw).__name__}")
        data = bytes(raw)
        digest = hashlib.sha256(data).hexdigest()
        self._write_once(self._target_path(digest, ".bin"), data)
        return digest

    def put_json(self, payload: Any) -> str:
        """Persist canonical UTF-8 JSON once under `<root>/_bodies/<h[:2]>/<h>.json`."""
        raw = canonical_json_bytes(payload)
        digest = hashlib.sha256(raw).hexdigest()
        self._write_once(self._target_path(digest, ".json"), raw)
        return digest

    def exists(self, sha256: str) -> bool:
        """Pure read-only existence check; never creates directories or files."""
        digest = self._normalize_hash(sha256)
        if digest is None:
            return False
        return self._find_existing(digest, prefer=".json") is not None

    def get_bytes(self, sha256: str) -> bytes:
        """Read and verify raw bytes strictly read-only."""
        digest = self._require_hash(sha256)
        path = self._find_existing(digest, prefer=".bin")
        if path is None:
            raise OfflineMissError(f"body {digest} not found in {self.bodies_dir}")
        raw = path.read_bytes()
        actual = hashlib.sha256(raw).hexdigest()
        if actual != digest:
            raise BodyCorruptError(
                f"body {digest} integrity check failed: actual sha256={actual}"
            )
        return raw

    def get_json(self, sha256: str) -> Any:
        """Read, verify, and parse a JSON body strictly read-only."""
        digest = self._require_hash(sha256)
        path = self._find_existing(digest, prefer=".json")
        if path is None:
            raise OfflineMissError(f"body {digest} not found in {self.bodies_dir}")
        raw = path.read_bytes()
        actual = hashlib.sha256(raw).hexdigest()
        if actual != digest:
            raise BodyCorruptError(
                f"body {digest} integrity check failed: actual sha256={actual}"
            )
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BodyCorruptError(f"body {digest} contains invalid JSON: {exc}") from exc

    def list_hashes(self) -> list[str]:
        """Return sorted SHA-256 digests stored on disk without creating directories."""
        if not self.bodies_dir.is_dir():
            return []
        found: set[str] = set()
        for prefix_dir in self.bodies_dir.iterdir():
            if not prefix_dir.is_dir() or len(prefix_dir.name) != 2:
                continue
            for entry in prefix_dir.iterdir():
                if not entry.is_file() or entry.suffix not in {".json", ".bin"}:
                    continue
                stem = entry.stem
                if _SHA256_RE.fullmatch(stem) and stem[:2] == prefix_dir.name:
                    found.add(stem)
        return sorted(found)
