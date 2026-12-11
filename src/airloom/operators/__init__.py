"""Airflow operators shared by every spec kind and usable from native YAML Dags."""

from __future__ import annotations

from airloom.operators.dlt import DltResourceOperator

__all__ = ["DltResourceOperator"]
