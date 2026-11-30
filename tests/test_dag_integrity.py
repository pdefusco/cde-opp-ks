"""
DAG integrity tests: both DAGs parse, have the expected shape, and render their Windows commands for every
transport. CDEJobRunOperator only exists inside CDE, so a stand-in module is registered before parsing.

    pip install -r tests/requirements.txt && pytest -q tests
"""
import base64
import importlib
import json
import os
import sys
import types
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import BaseOperator  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"


class FakeCDEJobRunOperator(BaseOperator):
    template_fields = ("job_name", "variables", "overrides")

    def __init__(self, job_name, variables=None, overrides=None, connection_id=None, **kwargs):
        super().__init__(**kwargs)
        self.job_name, self.variables, self.overrides = job_name, variables or {}, overrides or {}


def _stub_cde_module():
    for name in ("cloudera", "cloudera.cdp", "cloudera.cdp.airflow", "cloudera.cdp.airflow.operators"):
        sys.modules.setdefault(name, types.ModuleType(name))
    mod = types.ModuleType("cloudera.cdp.airflow.operators.cde_operator")
    mod.CDEJobRunOperator = FakeCDEJobRunOperator
    sys.modules["cloudera.cdp.airflow.operators.cde_operator"] = mod


def load_dag(module_name, config=None):
    _stub_cde_module()
    # Env-var secrets backend answers Variable.get without touching the metadata DB.
    os.environ["AIRFLOW_VAR_TIDAL_POC_CONFIG"] = json.dumps(config or {})
    sys.path.insert(0, str(DAGS_DIR))
    try:
        sys.modules.pop(module_name, None)
        return importlib.import_module(module_name).dag
    finally:
        sys.path.remove(str(DAGS_DIR))


def test_scenario1_shape():
    dag = load_dag("tidal_poc_scenario1_modernized")
    assert set(dag.task_ids) == {"step5_cde_spark", "verify_load"}
    assert dag.get_task("verify_load").upstream_task_ids == {"step5_cde_spark"}
    assert dag.schedule_interval is None  # event-driven by NiFi by default


def test_scenario2_shape_follows_tidal_order():
    dag = load_dag("tidal_poc_scenario2_lift_and_shift")
    chain = ["win_to_win_move", "win_to_edge", "build_cleanup_manifest", "win_cleanup", "edge_to_hdfs",
             "choose_step5_engine"]
    for up, down in zip(chain, chain[1:]):
        assert down in dag.get_task(up).downstream_task_ids
    assert dag.get_task("choose_step5_engine").downstream_task_ids == {"step5_edge_python", "step5_cde_spark"}
    assert dag.get_task("verify_load").upstream_task_ids == {"step5_edge_python", "step5_cde_spark"}
    assert dag.max_active_runs == 1


@pytest.mark.parametrize("transport,expected_type", [
    ("winrm", "WinRMOperator"), ("ssh", "SSHOperator"), ("smb", "PythonOperator"),
])
def test_windows_transport_switch(transport, expected_type):
    pytest.importorskip({"winrm": "airflow.providers.microsoft.winrm",
                         "ssh": "airflow.providers.ssh",
                         "smb": "airflow.providers.samba"}[transport])
    dag = load_dag("tidal_poc_scenario2_lift_and_shift", {"windows_transport": transport})
    for task_id in ("win_to_win_move", "win_cleanup"):
        assert type(dag.get_task(task_id)).__name__ == expected_type


def test_ssh_transport_renders_encoded_powershell():
    dag = load_dag("tidal_poc_scenario2_lift_and_shift", {"windows_transport": "ssh"})
    task = dag.get_task("win_cleanup")
    env = dag.get_template_env()
    ti = types.SimpleNamespace(xcom_pull=lambda task_ids: {"files": ["a.csv"], "ps_list": "'a.csv','o''b.csv'"})
    rendered = env.from_string(task.command).render(ti=ti)
    payload = rendered.rsplit(" ", 1)[-1]
    script = base64.b64decode(payload).decode("utf-16-le")
    assert "@('a.csv','o''b.csv')" in script
    assert "Remove-Item" in script


def test_cleanup_manifest_decodes_ssh_xcom():
    mod_dag = load_dag("tidal_poc_scenario2_lift_and_shift")
    build = mod_dag.get_task("build_cleanup_manifest").python_callable
    stdout = base64.b64encode(b"a.csv\nb'c.csv\n").decode()
    out = build(ti=types.SimpleNamespace(xcom_pull=lambda task_ids: stdout))
    assert out == {"files": ["a.csv", "b'c.csv"], "ps_list": "'a.csv','b''c.csv'"}


def test_step5_engine_branch(monkeypatch):
    dag = load_dag("tidal_poc_scenario2_lift_and_shift", {"step5_engine": "cde_spark"})
    assert dag.get_task("choose_step5_engine").python_callable() == "step5_cde_spark"
    args = dag.get_task("step5_cde_spark").overrides["spark"]["args"]
    assert args[args.index("--batch-id") + 1] == "{{ ts_nodash }}"
