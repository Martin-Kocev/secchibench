"""Safe subprocess execution with actionable failures."""

from __future__ import annotations

import dataclasses
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path


class CommandError(RuntimeError):
    def __init__(self, command: Sequence[str], returncode: int, output: str) -> None:
        rendered = subprocess.list2cmdline(list(command))
        super().__init__(f"Command failed with exit code {returncode}: {rendered}\n{output}".rstrip())
        self.command = tuple(command)
        self.returncode = returncode
        self.output = output


@dataclasses.dataclass(frozen=True)
class CommandResult:
    command: tuple[str, ...]
    returncode: int
    output: str


def run(
    command: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str] | None = None,
    check: bool = True,
) -> CommandResult:
    if not command or any(not isinstance(part, str) or not part for part in command):
        raise ValueError("command must contain non-empty strings")
    completed = subprocess.run(
        list(command),
        cwd=cwd,
        env=dict(env) if env is not None else None,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    result = CommandResult(tuple(command), completed.returncode, completed.stdout)
    if check and completed.returncode:
        raise CommandError(command, completed.returncode, completed.stdout)
    return result
