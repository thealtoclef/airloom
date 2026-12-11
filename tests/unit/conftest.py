"""Unit-tier fixtures: the sample bundle loaded once per module through Airflow's DagBag."""

from __future__ import annotations

import pytest

from tests._helpers import load_dagbag
from tests.conftest import BUNDLE


@pytest.fixture(scope="module")
def dagbag():
    return load_dagbag(BUNDLE)
