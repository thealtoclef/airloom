"""Callbacks referenced by name from the fixture project file."""

from __future__ import annotations

from typing import Any


def on_failure(context: Any) -> None:
    return None


def on_dbt_warning(context: Any) -> None:
    return None
