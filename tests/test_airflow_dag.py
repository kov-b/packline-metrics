"""Load the DAG against a tiny Airflow stub and check task order and rendered commands.

Installing Airflow in CI is heavy, so these tests stub ``DAG`` and ``BashOperator``
and render each ``bash_command`` with Jinja the way Airflow would.
"""

import importlib.util
import sys
import types
from pathlib import Path

import jinja2

ROOT = Path(__file__).resolve().parents[1]


class _Task:
    def __init__(self, task_id, bash_command, **kwargs):
        self.task_id = task_id
        self.bash_command = bash_command
        self.kwargs = kwargs
        self.downstream = set()
        _Dag.current.tasks[task_id] = self

    def __rshift__(self, other):
        self.downstream.add(other.task_id)
        return other


class _Dag:
    current = None

    def __init__(self, dag_id, **kwargs):
        self.dag_id = dag_id
        self.kwargs = kwargs
        self.tasks = {}

    def __enter__(self):
        _Dag.current = self
        return self

    def __exit__(self, *exc):
        _Dag.current = None


def _load_dag():
    airflow = types.ModuleType("airflow")
    airflow.DAG = _Dag
    operators = types.ModuleType("airflow.operators")
    bash = types.ModuleType("airflow.operators.bash")
    bash.BashOperator = _Task
    sys.modules.update({"airflow": airflow, "airflow.operators": operators, "airflow.operators.bash": bash})
    try:
        spec = importlib.util.spec_from_file_location("packline_daily", ROOT / "airflow/dags/packline_daily.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        for name in ("airflow", "airflow.operators", "airflow.operators.bash"):
            sys.modules.pop(name, None)
    return module.dag


def _render(command, variables):
    class _Var:
        def get(self, key, default=None):
            return variables.get(key, default)

    return jinja2.Template(command).render(ds="2026-12-03", var={"value": _Var()})


def test_dag_task_order():
    dag = _load_dag()
    assert dag.dag_id == "packline_daily_warehouse"
    edges = {task_id: task.downstream for task_id, task in dag.tasks.items()}
    assert edges["generate_raw"] == {"transform"}
    assert edges["transform"] == {"quality_gate", "stream_counts"}
    assert edges["quality_gate"] == {"publish_marts"}
    assert edges["publish_marts"] == {"load_redshift"}
    assert edges["stream_counts"] == {"reconcile_stream"}
    assert dag.tasks["quality_gate"].kwargs["retries"] == 0
    assert dag.kwargs["default_args"]["retries"] == 2


def test_commands_render_for_run_date():
    dag = _load_dag()
    rendered = {t: _render(task.bash_command, {}) for t, task in dag.tasks.items()}
    assert rendered["transform"] == (
        "python -m src.packline.pipeline transform --lake data/lake --run-date 2026-12-03"
    )
    assert rendered["generate_raw"].endswith("--rows 100000")
    assert "--max-quarantine-rate 0.05" in rendered["quality_gate"]
    assert "--execute" not in rendered["load_redshift"]


def test_redshift_load_executes_only_with_workgroup():
    dag = _load_dag()
    command = _render(
        dag.tasks["load_redshift"].bash_command,
        {"packline_redshift_workgroup": "packline-warehouse", "packline_lake": "s3://lake"},
    )
    assert command == (
        "python -m src.packline.redshift_load --lake s3://lake --run-date 2026-12-03"
        " --workgroup 'packline-warehouse' --execute"
    )
