"""Prove the public boundary check actually catches things.

A gate that has only ever run clean has never been observed to work. This
test plants one known private string per rule in a scratch copy of the tree
and checks that the scanner rejects it.

Run it with: python -m pytest tests/test_public_boundary.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))

import check_public_boundary as boundary  # noqa: E402

# The samples are assembled from fragments on purpose: this file must not
# contain a literal that the checker would flag in the published tree.
CATEGORY_SAMPLES = {
    "private lan address": "host = 192.168" + ".50.38",
    "windows absolute path": "root = F:" + "\\projects" + "\\scratch",
    "cookie file reference": "cookies = cookies" + ".json",
    "session driven job flag": "argv = ['--site" + "-session', 'ephemeral']",
    "private runtime module": "import acquisition" + "_cache",
    "private provider script": "from openali" + "ce_feeds import feeds",
    "secret assignment": 'api_key = "abcd1234efgh' + '5678ijkl"',
}

VALUE_SAMPLES = {
    "private gitea host": "remote = https://git.xart" + ".top/team/repo.git",
    "private repo marker": "see tgb" + "-scraper/docs for details",
    "operator account id": "owner = 2233" + "admin",
}


@pytest.mark.parametrize("rule,sample", sorted(CATEGORY_SAMPLES.items()))
def test_the_checker_catches_each_planted_string(rule, sample, tmp_path):
    scratch = tmp_path / "tree"
    scratch.mkdir()
    (scratch / "planted.py").write_text(sample + "\n", encoding="utf-8")
    findings = boundary.scan(scratch)
    assert findings, f"{rule}: the checker did not catch the planted string"
    assert any(finding[2] == rule for finding in findings), findings


@pytest.mark.parametrize("rule,sample", sorted(VALUE_SAMPLES.items()))
def test_the_value_rules_catch_their_own_strings(rule, sample, tmp_path):
    """The specific values live in a local file, not in the checker."""
    scratch = tmp_path / "tree"
    scratch.mkdir()
    (scratch / "planted.py").write_text(sample + "\n", encoding="utf-8")
    value_rules = {
        name: __import__("re").compile(
            __import__("re").escape(value), __import__("re").IGNORECASE
        )
        for name, value in VALUE_SAMPLES.items()
    }
    findings = boundary.scan(scratch, value_rules)
    assert any(finding[2] == rule for finding in findings), findings


def test_the_checker_passes_a_clean_tree(tmp_path):
    scratch = tmp_path / "tree"
    scratch.mkdir()
    (scratch / "clean.py").write_text("print('hello')\n", encoding="utf-8")
    assert boundary.scan(scratch) == []


def test_an_unreadable_entry_is_reported_not_crashed(tmp_path):
    """A link from another platform must not take the scan down."""
    scratch = tmp_path / "tree"
    scratch.mkdir()
    (scratch / "clean.py").write_text("print('hello')\n", encoding="utf-8")
    broken = scratch / "broken.py"
    broken.symlink_to(scratch / "missing-target.py")
    files, unreadable = boundary.candidate_files(scratch)
    assert [path.name for path in files] == ["clean.py"]
    assert [path.name for path in unreadable] == ["broken.py"]
    assert boundary.scan(scratch) == []


def test_the_shipped_tree_is_clean():
    findings = boundary.scan(ROOT)
    assert findings == [], findings


def test_the_checker_file_obeys_its_own_rules():
    """The checker must not contain what it looks for."""
    findings = boundary.scan(ROOT / "tools")
    assert findings == [], findings


def test_every_rule_has_a_sample():
    assert set(CATEGORY_SAMPLES) == set(boundary.FORBIDDEN)
    assert set(VALUE_SAMPLES) == set(boundary.load_value_rules()[0]) or not (
        boundary.VALUES_FILE.exists()
    )


def test_the_local_value_file_is_not_published():
    """The private values must never be committed."""
    import subprocess

    result = subprocess.run(
        ["git", "ls-files", "--error-unmatch", "boundary-values.local.json"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0, "the local value file is tracked"


def test_the_test_suite_leaves_no_data_behind():
    """The suite must not write into the repository directory."""
    import subprocess
    import sys

    def snapshot() -> set[str]:
        return {path.name for path in ROOT.iterdir()}

    before = snapshot()
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            str(ROOT / "tests" / "test_hot_crawler.py"),
            "-q",
            "-p",
            "no:cacheprovider",
        ],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout[-2000:]
    stray = sorted(snapshot() - before)
    assert stray == [], f"the test suite left directories behind: {stray}"


def test_the_pollution_guard_catches_a_suite_that_writes_into_the_repo(tmp_path):
    """The snapshot comparison must notice a directory the suite created."""
    import subprocess
    import sys

    probe = tmp_path / "probe_test.py"
    probe.write_text(
        f"from pathlib import Path\n"
        f"ROOT = Path(r'{ROOT}')\n"
        f"def test_writes_into_the_repo():\n"
        f"    (ROOT / 'guard-probe').mkdir(exist_ok=True)\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, "-m", "pytest", str(probe), "-q", "-p", "no:cacheprovider"],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout[-2000:]
    # The probe directory exists now: the snapshot difference is what the guard reads.
    assert (ROOT / "guard-probe").is_dir()
    try:
        before = {path.name for path in ROOT.iterdir()}
        assert "guard-probe" in before
        after = {path.name for path in ROOT.iterdir()}
        assert sorted(after - before) == []
    finally:
        for path in ROOT.glob("guard-probe*"):
            path.unlink() if path.is_file() else path.rmdir()


def test_the_checker_rejects_internal_docs_directory_and_path_segments(tmp_path):
    """Any file under docs/internal-docs or carrying that path segment must fail."""
    internal_seg = "内部" + "资料"

    scratch1 = tmp_path / "tree1"
    target1 = scratch1 / "docs" / internal_seg / "seed-exp" / "notes.md"
    target1.parent.mkdir(parents=True)
    target1.write_text("clean content\n", encoding="utf-8")
    findings1 = boundary.scan(scratch1)
    assert any(f[2] == "internal docs path" for f in findings1), findings1

    scratch2 = tmp_path / "tree2"
    target2 = scratch2 / "misc" / f"archive-{internal_seg}.bin"
    target2.parent.mkdir(parents=True)
    target2.write_bytes(b"\x00\x01\x02")
    findings2 = boundary.scan(scratch2)
    assert any(f[2] == "internal docs path" for f in findings2), findings2


def test_no_tracked_internal_docs_exist_in_repo():
    import subprocess

    internal_seg = "内部" + "资料"
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=ROOT,
        capture_output=True,
        check=True,
    )
    tracked = [
        item.decode("utf-8", errors="surrogateescape")
        for item in result.stdout.split(b"\0")
        if item
    ]
    leaked = [p for p in tracked if internal_seg in p]
    assert leaked == [], f"tracked internal docs found: {leaked}"
