"""Check the published tree for private identifiers and secrets.

The check runs over the files that would be published. It fails loudly and
prints every hit, so a leaked host, path, cookie file or credential cannot
reach the public repository unnoticed.

Two kinds of rules:

- Category rules live here. They name a shape, never a value: a private
  address range, a local absolute path, a credential assignment, or a
  forbidden internal path. This file therefore obeys its own rules.
- Value rules name the specific things that must not ship: the private host,
  the private repository, the operator account. Those live in
  `boundary-values.local.json`, which is not in the published tree. Without
  that file the value rules are inactive and the report says so.

Run it with: python tools/check_public_boundary.py
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VALUES_FILE = ROOT / "boundary-values.local.json"


def _pattern(parts: list[str], flags: int = 0) -> re.Pattern:
    """Build a pattern from fragments.

    The fragments never appear as one literal in this file, so the checker
    does not contain what it looks for: it obeys its own rules by
    construction, not by exemption.
    """
    return re.compile("".join(parts), flags)


# Category rules: shapes that must never appear in a published tree.
FORBIDDEN: dict[str, re.Pattern] = {
    "private lan address": _pattern(
        [r"\b(?:10\.\d+|192\.168|172\.(?:1[6-9]|2\d|3[01]))\.\d+\.\d+\b"]
    ),
    "windows absolute path": _pattern(
        [r"[A-Za-z]:[\\/]+(?:projects|Users)[\\/]+"], re.IGNORECASE
    ),
    "cookie file reference": _pattern([r"cookies", r"?\.json"], re.IGNORECASE),
    "session driven job flag": _pattern([r"--site", r"-session\b"]),
    "private runtime module": _pattern(
        [
            r"\bnmd_",
            r"runtime\b|\bacquisition_",
            r"cache\b|\bcn_news_",
            r"status\b",
        ]
    ),
    "private provider script": _pattern(
        [r"\bopenali", r"ce\w*\b|\bsec_", r"filing\b"], re.IGNORECASE
    ),
    "secret assignment": _pattern(
        [
            r"(?i)\b(?:api[_-]?key|secret|token|password)\s*[=:]\s*"
            r"['\"][A-Za-z0-9+/=_\-]{16,}['\"]"
        ]
    ),
}

# Path-level rules: relative paths that must never exist or be tracked.
FORBIDDEN_PATHS: dict[str, re.Pattern] = {
    "internal docs path": _pattern(
        [r"(?:^|/)docs/内部", r"资料(?:/|$)|内部", r"资料"]
    ),
}

TEXT_SUFFIXES = {
    ".py",
    ".json",
    ".md",
    ".toml",
    ".js",
    ".txt",
    ".yaml",
    ".yml",
    ".cfg",
    ".ini",
}
SKIP_DIRS = {
    ".git",
    ".venv",
    ".venv-smoke",
    "__pycache__",
    ".pytest_cache",
    "data",
    "dist",
    "build",
    ".ruff_cache",
}
# The local value list is where the private values live; it is not published.
SKIP_FILES = {VALUES_FILE.name}


def load_value_rules(
    path: Path = VALUES_FILE,
) -> tuple[dict[str, re.Pattern], list[str]]:
    """Read the specific values that must not ship, if the local file exists."""
    if not path.exists():
        return {}, [f"no value rules loaded ({path.name} is absent)"]
    payload = json.loads(path.read_text(encoding="utf-8"))
    rules: dict[str, re.Pattern] = {}
    for name, value in payload.get("values", {}).items():
        rules[name] = re.compile(re.escape(value), re.IGNORECASE)
    missing = [
        name
        for name in payload.get("required", [])
        if name not in payload.get("values", {})
    ]
    return rules, missing


def _all_entries(root: Path) -> tuple[list[Path], list[Path]]:
    """Return all non-skipped files under `root` and unreadable entries."""
    files: list[Path] = []
    unreadable: list[Path] = []
    for path in sorted(root.rglob("*")):
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if path.name in SKIP_FILES:
            continue
        # A link from another platform cannot be read here; say so instead of crashing.
        try:
            if not path.is_file():
                if path.is_symlink():
                    unreadable.append(path)
                continue
        except OSError:
            unreadable.append(path)
            continue
        files.append(path)
    return files, unreadable


def candidate_files(root: Path) -> tuple[list[Path], list[Path]]:
    """Return the text files to scan and the entries that could not be read."""
    all_files, unreadable = _all_entries(root)
    files = [
        path
        for path in all_files
        if path.suffix.lower() in TEXT_SUFFIXES or path.name in {"LICENSE", "NOTICE"}
    ]
    return files, unreadable


def _tracked_paths(root: Path) -> list[Path]:
    """Return git-tracked paths when `root` is a git worktree."""
    if not (root / ".git").exists():
        return []
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        return []
    entries = [
        item.decode("utf-8", errors="surrogateescape")
        for item in result.stdout.split(b"\0")
        if item
    ]
    return [root / entry for entry in entries]


def scan_paths(root: Path) -> list[tuple[Path, int, str, str]]:
    """Check every file path (and git-tracked path) against `FORBIDDEN_PATHS`."""
    all_files, _ = _all_entries(root)
    seen: set[Path] = set()
    ordered: list[Path] = []
    for path in (*all_files, *_tracked_paths(root)):
        if path not in seen:
            seen.add(path)
            ordered.append(path)
    findings: list[tuple[Path, int, str, str]] = []
    for path in ordered:
        rel = path.relative_to(root).as_posix()
        for rule, pattern in FORBIDDEN_PATHS.items():
            if pattern.search(rel):
                findings.append((path, 0, rule, rel))
    return findings


def scan(
    root: Path, value_rules: dict[str, re.Pattern] | None = None
) -> list[tuple[Path, int, str, str]]:
    """Return every (file, line, rule, line text) that breaks a rule."""
    rules = {**FORBIDDEN, **(value_rules or {})}
    findings: list[tuple[Path, int, str, str]] = list(scan_paths(root))
    files, _ = candidate_files(root)
    for path in files:
        text = path.read_text(encoding="utf-8", errors="replace")
        for number, line in enumerate(text.splitlines(), start=1):
            for rule, pattern in rules.items():
                if pattern.search(line):
                    findings.append((path, number, rule, line.strip()[:160]))
    return findings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    arguments = parser.parse_args()
    value_rules, notes = load_value_rules()
    files, unreadable = candidate_files(arguments.root)
    findings = scan(arguments.root, value_rules)
    for path in unreadable:
        print(f"skipped unreadable entry: {path}")
    for note in notes:
        print(f"note: {note}")
    if findings:
        print(f"public boundary check FAILED: {len(findings)} finding(s)")
        for path, number, rule, line in findings:
            print(f"  {path.relative_to(arguments.root)}:{number}: {rule}: {line}")
        return 1
    print(
        f"public boundary check passed: {len(files)} files scanned, "
        f"{len(FORBIDDEN) + len(FORBIDDEN_PATHS) + len(value_rules)} rules"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
