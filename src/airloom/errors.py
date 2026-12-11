"""The one error type a spec build raises. Always tied to the file at fault."""

from __future__ import annotations

from pathlib import Path


class AirloomError(Exception):
    """A spec, project, defaults or environment file is invalid."""

    def __init__(self, *, path: Path | str, message: str) -> None:
        super().__init__(f"{path}: {message}")
        self.path = str(path)
        self.message = message
