"""What every kind shares: schedules, defaults sets, default_args and params."""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag, rewrite


def test_dlt_schedule_is_a_cron_trigger_in_its_timezone(dagbag: DagBag) -> None:
    from airflow.sdk import CronTriggerTimetable

    timetable = dagbag.dags["dlt__demo"].timetable
    assert isinstance(timetable, CronTriggerTimetable)
    assert (timetable.expression, str(timetable.timezone)) == ("0 2 * * *", "Asia/Ho_Chi_Minh")


def test_a_cron_preset_airflow_accepts_is_accepted(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dlt__demo.airloom.yaml", old='cron: "0 2 * * *"', new="cron: '@quarterly'")

    assert load_dagbag(bundle).dags["dlt__demo"].timetable.expression == "0 0 1 */3 *"


def test_cron_and_assets_together_run_on_either(tmp_path: Path) -> None:
    from airflow.sdk import AssetOrTimeSchedule

    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dbt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("schedule:\n", 'schedule:\n  cron: "0 3 * * *"\n  timezone: UTC\n'))

    timetable = load_dagbag(bundle).dags["dbt__demo"].timetable
    assert isinstance(timetable, AssetOrTimeSchedule)
    assert sorted(a.uri for a in timetable.asset_condition.objects) == [
        "duckdb://warehouse/demo/orders",
        "duckdb://warehouse/demo/users",
    ]


def test_defaults_set_is_applied_explicitly(dagbag: DagBag) -> None:
    from airloom_demo.alerts import on_failure

    task = dagbag.dags["dlt__demo"].get_task("load_first")
    assert (task.retries, task.retry_delay, task.queue) == (2, timedelta(seconds=300), "ingest")
    assert task.owner == "data-platform"
    assert task.on_failure_callback == [on_failure]
    assert dagbag.dags["dlt__demo"].tags == {"ingest"}


def test_pod_override_survives_serialization_and_merges_with_the_base_pod(tmp_path: Path) -> None:
    from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator
    from airflow.serialization.serialized_objects import DagSerialization
    from kubernetes.client import models as k8s

    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="      retries: 2\n",
        new="""\
      retries: 2
      executor_config:
        pod_override:
          spec:
            serviceAccountName: etl
            containers: [{name: base}]
            initContainers:
              - name: proxy
                image: example.com/proxy:1
                restartPolicy: Always
                startupProbe: {tcpSocket: {port: 5000}}
""",
    )
    dag = load_dagbag(bundle).dags["dlt__demo"]
    serialized = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    base_pod = k8s.V1Pod(
        spec=k8s.V1PodSpec(
            containers=[k8s.V1Container(name="base", image="example.com/airflow:1")],
            init_containers=[k8s.V1Container(name="existing-init")],
        )
    )
    for task_id in ("load_first", "load"):
        override = PodGenerator.from_obj(serialized.task_dict[task_id].executor_config)
        pod = PodGenerator.reconcile_pods(base_pod, override)
        assert pod.spec.containers[0].image == "example.com/airflow:1"
        assert pod.spec.service_account_name == "etl"
        assert pod.spec.init_containers is not None
        existing, proxy = pod.spec.init_containers
        assert existing.name == "existing-init"
        assert (proxy.name, proxy.restart_policy, proxy.startup_probe.tcp_socket.port) == ("proxy", "Always", 5000)


def test_spec_executor_config_adds_a_pod_override_to_the_dag(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
executor_config:
  pod_override:
    spec:
      serviceAccountName: spec-etl
      containers: [{name: base}]
      initContainers:
        - name: proxy
          image: example.com/proxy:1
          restartPolicy: Always
          startupProbe: {tcpSocket: {port: 5000}}
""",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]
    task = dag.get_task("load_first")
    config = task.executor_config
    assert config is not None
    pod = config["pod_override"]

    assert pod.spec.service_account_name == "spec-etl"
    assert pod.spec.init_containers[0].restart_policy == "Always"


def test_a_misspelled_pod_override_field_is_an_error_at_the_field(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
executor_config:
  pod_override:
    spec:
      containers: [{name: base}]
      initContianers: [{name: proxy}]
""",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]

    assert re.search(
        r"dlt__demo\.airloom\.yaml:15:\d+: executor_config\.pod_override\.spec\.initContianers: Extra inputs are not permitted",
        error,
    )


def test_a_null_pod_override_is_an_error_at_pod_override(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
executor_config:
  pod_override: null
""",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]

    assert re.search(
        r"dlt__demo\.airloom\.yaml:12:\d+: Pod override must be a Kubernetes Pod mapping",
        error,
    )


def test_spec_default_args_override_the_selected_defaults_set(tmp_path: Path) -> None:
    from airloom_demo.alerts import on_dbt_warning

    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
default_args:
  retries: 5
  execution_timeout: 60
  on_failure_callback: alert_on_dbt_warning
""",
    )

    task = load_dagbag(bundle).dags["dlt__demo"].get_task("load_first")

    assert (task.retries, task.execution_timeout) == (5, timedelta(seconds=60))
    assert (task.retry_delay, task.queue) == (timedelta(seconds=300), "ingest")
    assert task.on_failure_callback == [on_dbt_warning]


@pytest.mark.parametrize(
    ("default_args", "expected"),
    [
        ("colour: blue", "default_args 'colour' is not an argument of Airflow's BaseOperator"),
        (
            "on_failure_callback: {alert_on_failure: true}",
            "default_args 'on_failure_callback' must be a callable alias or a list of aliases",
        ),
        (
            "on_failure_callback: [alert_on_failure, 7]",
            "default_args 'on_failure_callback' must be a callable alias or a list of aliases",
        ),
        ("execution_timeout: .inf", "default_args 'execution_timeout' is not a representable duration"),
        ("executor_config: []", "executor_config must be a mapping"),
        ("default_args: {retries: 2}", "default_args 'default_args' is set by airloom"),
    ],
)
def test_invalid_spec_default_args_are_errors_at_the_spec(tmp_path: Path, default_args: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new=f"source: demo\ndefault_args:\n  {default_args}\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]

    assert re.search(rf"dlt__demo\.airloom\.yaml:12:\d+: {re.escape(expected)}", error)


def test_spec_default_args_null_clears_an_inherited_callback(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\ndefault_args:\n  on_failure_callback: null\n",
    )

    task = load_dagbag(bundle).dags["dlt__demo"].get_task("load_first")
    assert task.on_failure_callback == []


def test_an_unknown_callback_alias_in_a_spec_list_points_at_its_element(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
default_args:
  on_failure_callback:
    - alert_on_failure
    - missing
""",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]

    assert re.search(
        r"dlt__demo\.airloom\.yaml:14:\d+: Callable 'missing' is not declared in the project file",
        error,
    )


def test_spec_executor_config_overrides_the_defaults_set_executor_config(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="      retries: 2\n",
        new="      executor_config: {pod_template_file: /opt/airflow/pod.yaml}\n      retries: 2\n",
    )
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nexecutor_config: {pod_template_file: /opt/airflow/other.yaml}\n",
    )

    task = load_dagbag(bundle).dags["dlt__demo"].get_task("load_first")
    assert task.executor_config == {"pod_template_file": "/opt/airflow/other.yaml"}


def test_spec_executor_config_and_default_args_cannot_both_set_executor_config(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
default_args:
  executor_config: {pod_template_file: /opt/airflow/a.yaml}
executor_config: {pod_template_file: /opt/airflow/b.yaml}
""",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "executor_config is set in both the spec and its default_args" in error


def test_empty_spec_executor_config_still_conflicts_with_default_args_executor_config(
    tmp_path: Path,
) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
default_args:
  executor_config: {pod_template_file: /opt/airflow/a.yaml}
executor_config: {}
""",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "executor_config is set in both the spec and its default_args" in error


def test_empty_spec_executor_config_clears_the_defaults_set_executor_config(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="      retries: 2\n",
        new="      executor_config: {pod_template_file: /opt/airflow/pod.yaml}\n      retries: 2\n",
    )
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nexecutor_config: {}\n",
    )

    task = load_dagbag(bundle).dags["dlt__demo"].get_task("load_first")
    assert task.executor_config == {}


@pytest.mark.parametrize(
    ("default_args", "expected"),
    [
        ("colour: blue", "default_args 'colour' is not an argument of Airflow's BaseOperator"),
        ("task_id: x", "default_args 'task_id' is set by airloom"),
        ("execution_timeout: an hour", "default_args 'execution_timeout' is a duration in seconds"),
        ("executor_config: {pod_override: proxy}", "Pod override must be a Kubernetes Pod mapping"),
        ("on_success_callback: nope", "Callable 'nope' is not declared in the project file"),
    ],
)
def test_invalid_default_args_are_errors_naming_the_defaults_set(tmp_path: Path, default_args, expected) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old="      retries: 2\n", new=f"      {default_args}\n      retries: 2\n")

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    # the defaults set is in the project file; the error is at the value, on the inserted line
    assert re.search(rf"airloom\.yaml:7:\d+: {re.escape(expected)}", error)


def test_a_spec_declares_params_next_to_the_kinds_own(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nparams:\n  since: {type: [string, 'null'], default: null, format: date}\n",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]

    assert dag.params.dump() == {"refresh": None, "since": None}
    assert dag.params.get_param("since").schema == {"type": ["string", "null"], "format": "date"}


def test_a_param_without_default_is_required_at_trigger_time(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    rewrite(spec, old='schedule:\n  cron: "0 2 * * *"\n  timezone: Asia/Ho_Chi_Minh\n', new="")
    rewrite(spec, old="source: demo\n", new="source: demo\nparams:\n  cutoff: {type: string, description: Last day}\n")

    param = load_dagbag(bundle).dags["dlt__demo"].params.get_param("cutoff")

    assert not param.has_value
    assert param.description == "Last day"


def test_a_kinds_own_param_cannot_be_redeclared(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nparams:\n  refresh: {default: drop_data}\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "Param 'refresh' is set by airloom" in error


def test_a_defaults_set_section_the_kind_does_not_use_is_an_error(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="    tags: [ingest]\n",
        new="    tags: [ingest]\n    cosmos: {execution_mode: local}\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "Defaults set 'ingest' has cosmos, which kind: dlt does not use" in error


def test_a_scheduled_dag_cannot_require_a_param(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nparams:\n  cutoff: {type: string}\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "Param 'cutoff' has no default, which only an unscheduled DAG allows" in error
