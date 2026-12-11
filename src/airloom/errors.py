"""The one error type a spec build raises. Always tied to the file at fault, and to the value when there is one."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError

Key = tuple[str | int, ...]


@dataclass(frozen=True)
class Problem:
    """One thing wrong in a file. `key` is the path of the value at fault; `None` means the file as a whole."""

    message: str
    key: Key | None = None


class AirloomError(Exception):
    """A spec, project, defaults or environment file is invalid."""

    def __init__(self, *, path: Path | str, message: str, key: Key | None = None) -> None:
        self.set_problems(path=path, problems=(Problem(message=message, key=key),))

    @classmethod
    def from_validation_error(cls, *, path: Path | str, error: ValidationError) -> AirloomError:
        """One problem per pydantic error, each at its own location."""
        exc = cls.__new__(cls)
        exc.set_problems(
            path=path,
            problems=tuple(
                Problem(message=f"{'.'.join(str(p) for p in e['loc']) or '<root>'}: {e['msg']}", key=tuple(e["loc"]))
                for e in error.errors(include_url=False)
            ),
        )
        return exc

    def set_problems(self, *, path: Path | str, problems: tuple[Problem, ...]) -> None:
        self.path = str(path)
        self.problems = problems
        Exception.__init__(self, self.describe())

    def describe(self) -> str:
        return "\n".join(f"{self.path}: {problem.message}" for problem in self.problems)
