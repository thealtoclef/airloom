from __future__ import annotations

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset

with DAG(dag_id="consumer__demo_orders", schedule=[Asset("duckdb://local/demo/orders")]):
    EmptyOperator(task_id="noop")
