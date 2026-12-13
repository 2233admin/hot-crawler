"""Run OpenCLI commands.

OpenCLI already carries the site adapters, their login handling and their
anti-bot handling, so this module only starts a command and hands back its
output. Every piece of state lives on the runner instance; nothing is kept in
module globals, so two runners in one process cannot influence each other.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path


class OpenCliError(RuntimeError):
    """OpenCLI could not produce a usable payload."""


def opencli_command() -> str:
    """The OpenCLI executable: the npm shim on Windows, otherwise PATH."""
    shim = Path.home() / "AppData/Roaming/npm/opencli.cmd"
    if os.name == "nt" and shim.exists():
        return str(shim)
    found = shutil.which("opencli")
    return found or "opencli"


class OpenCliRunner:
    """Runs one OpenCLI command at a time and parses its JSON output."""

    def __init__(self, command: str | None = None, timeout: float = 180) -> None:
        self.command = command or opencli_command()
        self.timeout = timeout

    def run(
        self, argv: list[str], timeout: float | None = None
    ) -> subprocess.CompletedProcess:
        """Run one command and return the completed process."""
        return subprocess.run(
            [self.command, *argv],
            capture_output=True,
            timeout=self.timeout if timeout is None else timeout,
            check=False,
        )

    def payload(self, argv: list[str], timeout: float | None = None) -> dict | list:
        """Run one command and return its parsed JSON payload.

        Raises `OpenCliError` with the upstream detail when the command fails
        or answers with something that is not JSON.
        """
        process = self.run(argv, timeout)
        if process.returncode != 0:
            detail = (
                (process.stderr or process.stdout).decode("utf-8", "replace").strip()
            )
            raise OpenCliError(f"opencli exited {process.returncode}: {detail[:300]}")
        text = process.stdout.decode("utf-8", "replace").strip()
        if not text:
            raise OpenCliError("opencli returned no output")
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise OpenCliError(f"opencli returned invalid JSON: {exc}") from exc
        if isinstance(payload, dict) and payload.get("ok") is False:
            raise OpenCliError(
                f"opencli reported failure: {str(payload.get('error'))[:200]}"
            )
        return payload
