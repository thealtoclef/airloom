"""The spec's copies of dlt's literal types, kept so building a DAG does not import dlt, match dlt's own."""

from __future__ import annotations

from typing import Any, get_args

import pytest
from dlt.common.schema.typing import TSchemaContractEntities, TSchemaEvolutionMode, TWriteDisposition
from dlt.common.typing import TRefreshMode

from airloom.operators.dlt import RefreshMode
from airloom.spec import SchemaContract, SchemaContractMode, WriteDisposition


@pytest.mark.parametrize(
    ("ours", "dlts"),
    [
        (WriteDisposition, TWriteDisposition),
        (SchemaContractMode, TSchemaEvolutionMode),
        (get_args(get_args(SchemaContract)[1])[0], TSchemaContractEntities),
        (RefreshMode, TRefreshMode),
    ],
)
def test_a_copied_literal_has_dlts_values(ours: Any, dlts: Any) -> None:
    assert set(get_args(ours)) == set(get_args(dlts))
