"""
Scenario 2 - "lift & shift": CDE Airflow replaces Tidal; the existing scripts keep running on the edge node.

    Tidal step                               Airflow task(s)
    1 Windows -> Windows CSV move            win_to_win_move          (transport chosen by config, TBD-WIN-CONN)
    2 Windows -> edge node                   win_to_edge              (SSH to edge node; edge node pulls the files)
    3 Windows cleanup                        build_cleanup_manifest -> win_cleanup (deletes exactly what step 2 copied)
    4 edge node -> HDFS                      edge_to_hdfs             (SSH: kinit + hdfs dfs -put + _MANIFEST)
    5 validate/transform -> SQL Server       choose_step5_engine -> step5_edge_python | step5_cde_spark
                                             verify_load (row-count check in SQL Server) -> edge_housekeeping

Every environment-specific value comes from the JSON Airflow Variable "tidal_poc_config" (keys = DEFAULTS).
The file is self-contained on purpose: CDE Airflow jobs are deployed as a single DAG file.
"""
from __future__ import annotations

import base64
import fnmatch
import logging
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.providers.ssh.operators.ssh import SSHOperator
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

log = logging.getLogger(__name__)

DEFAULTS = {
    # TBD-WIN-CONN: "winrm" | "ssh" | "smb" - set once the customer confirms how the Windows server is reachable.
    "windows_transport": "winrm",
    "winrm_conn_id": "win_winrm",
    "win_ssh_conn_id": "win_ssh",
    "smb_conn_id": "win_smb",
    "edge_ssh_conn_id": "edge_node_ssh",
    "mssql_conn_id": "mssql_poc",
    # Step 1 moves source -> staging, step 2 pulls staging, step 3 cleans staging.
    "win_source_dir": r"D:\feeds\inbound",
    "win_staging_dir": r"D:\feeds\staging",
    "smb_source_dir": "feeds/inbound",  # same folders relative to the SMB share (smb transport only)
    "smb_staging_dir": "feeds/staging",
    "file_pattern": "*.csv",
    # Edge node: scripts + an env file holding Windows/HDFS/Kerberos settings (see edge_node/conf/edge.env.example)
    "edge_scripts_dir": "/opt/tidal_poc/scripts",
    "edge_env_file": "/opt/tidal_poc/conf/edge.env",
    # Step 5 engine, read at run time so it can be flipped without redeploying:
    #   "edge_python" = today's script on the edge node, "cde_spark" = modernized step 5 on CDE Spark
    "step5_engine": "edge_python",
    "spark_job_name": "tidal-poc-step5-spark",
    "spark_landing_path": "/data/tidal_poc/landing",
    "spark_archive_path": "/data/tidal_poc/archive",
    "spark_quarantine_path": "/data/tidal_poc/quarantine",
    "spark_schema_file": "/app/mount/sample_schema.json",
    "spark_jdbc_url": "jdbc:sqlserver://TBD-MSSQL-HOST:1433;databaseName=poc;encrypt=true;trustServerCertificate=true",
    "spark_secret_dir": "/etc/dex/secrets/mssql-poc",  # VERIFY: CDE workload-credential mount path
    "schedule": "0 1 * * *",  # replaces the Tidal calendar/schedule
    "timezone": "UTC",  # set to the Tidal master's timezone so DST behaves the same
}


def load_config() -> dict:
    try:
        override = Variable.get("tidal_poc_config", default_var={}, deserialize_json=True)
    except Exception:  # metadata DB unreachable at parse time (CI, local lint)
        override = {}
    return {**DEFAULTS, **override}


CFG = load_config()
EDGE = f"source {CFG['edge_env_file']} && "
BATCH_ID = "{{ ts_nodash }}"


def notify_failure(context):
    """Tidal alert parity. Swap for email / MS Teams / ServiceNow provider as required."""
    ti = context["task_instance"]
    log.error("TIDAL-POC FAILURE dag=%s task=%s run=%s try=%s log=%s",
              ti.dag_id, ti.task_id, context["run_id"], ti.try_number, ti.log_url)


def ps_encode(script: str) -> str:
    """PowerShell -EncodedCommand payload (UTF-16LE base64) - avoids every shell-quoting problem over SSH."""
    return base64.b64encode(script.encode("utf-16-le")).decode()


# --------------------------------------------------------------------------- Windows steps (TBD-WIN-CONN)

def smb_move(src: str, dst: str, pattern: str):
    from airflow.providers.samba.hooks.samba import SambaHook

    with SambaHook(samba_conn_id=CFG["smb_conn_id"]) as hook:
        moved = [n for n in hook.listdir(src) if fnmatch.fnmatch(n, pattern)]
        for name in moved:
            hook.replace(f"{src}/{name}", f"{dst}/{name}")
    log.info("Moved %d file(s) %s -> %s", len(moved), src, dst)
    return moved


def smb_cleanup(staging: str, ti=None):
    from airflow.providers.samba.hooks.samba import SambaHook

    files = ti.xcom_pull(task_ids="build_cleanup_manifest")["files"]
    with SambaHook(samba_conn_id=CFG["smb_conn_id"]) as hook:
        for name in files:
            hook.remove(f"{staging}/{name}")
    log.info("Removed %d file(s) from %s", len(files), staging)


def windows_task(task_id: str, powershell: str, smb_callable, smb_kwargs: dict):
    """Build the same logical Windows step for whichever transport the customer ends up allowing."""
    transport = CFG["windows_transport"]
    if transport == "winrm":
        from airflow.providers.microsoft.winrm.operators.winrm import WinRMOperator

        return WinRMOperator(task_id=task_id, ssh_conn_id=CFG["winrm_conn_id"], command=powershell,
                             ps_path="powershell")
    if transport == "ssh":  # OpenSSH server on Windows
        return SSHOperator(task_id=task_id, ssh_conn_id=CFG["win_ssh_conn_id"],
                           command="powershell -NoProfile -NonInteractive -EncodedCommand "
                                   "{% filter ps_encode %}" + powershell + "{% endfilter %}")
    if transport == "smb":  # no remote execution, file operations over the share only
        return PythonOperator(task_id=task_id, python_callable=smb_callable, op_kwargs=smb_kwargs)
    raise ValueError(f"Unknown windows_transport {transport!r} (expected winrm | ssh | smb)")


# robocopy exit codes 0-7 mean success (files copied / nothing to copy / extras), >= 8 is a real failure.
WIN_TO_WIN_PS = f"""
robocopy '{CFG["win_source_dir"]}' '{CFG["win_staging_dir"]}' '{CFG["file_pattern"]}' /MOV /R:3 /W:10 /NP /NJH
if ($LASTEXITCODE -ge 8) {{ exit $LASTEXITCODE }}
exit 0
"""

WIN_CLEANUP_PS = f"""
$dir = '{CFG["win_staging_dir"]}'
$files = @({{{{ ti.xcom_pull(task_ids='build_cleanup_manifest')['ps_list'] }}}})
foreach ($f in $files) {{ Remove-Item -LiteralPath (Join-Path $dir $f) -ErrorAction Stop }}
Write-Output "Removed $($files.Count) file(s) from $dir"
"""


def build_cleanup_manifest(ti=None):
    """win_to_edge prints one transferred file name per line; only those get deleted on Windows."""
    raw = ti.xcom_pull(task_ids="win_to_edge") or ""
    if isinstance(raw, bytes):  # enable_xcom_pickling=True returns raw bytes
        raw = raw.decode()
    try:  # SSHOperator base64-encodes stdout unless XCom pickling is enabled
        raw = base64.b64decode(raw, validate=True).decode()
    except ValueError:
        pass
    files = [line.strip() for line in raw.splitlines() if line.strip()]
    if not files:
        raise AirflowSkipException("No files were transferred to the edge node; nothing to clean or load")
    ps_list = ",".join("'" + f.replace("'", "''") + "'" for f in files)
    return {"files": files, "ps_list": ps_list}


# --------------------------------------------------------------------------- step 5

def choose_step5_engine():
    engine = load_config()["step5_engine"]
    if engine not in ("edge_python", "cde_spark"):
        raise ValueError(f"Unknown step5_engine {engine!r}")
    return f"step5_{engine}"


def spark_args(batch_id: str) -> list[str]:
    return [
        "--landing-path", CFG["spark_landing_path"],
        "--archive-path", CFG["spark_archive_path"],
        "--quarantine-path", CFG["spark_quarantine_path"],
        "--schema-file", CFG["spark_schema_file"],
        "--jdbc-url", CFG["spark_jdbc_url"],
        "--secret-dir", CFG["spark_secret_dir"],
        "--batch-id", batch_id,
        "--load-run-id", "{{ run_id }}",
    ]


# At least one batch was audited for this run, and the target rows stamped with this run id are the union of
# the batches' valid keys: no fewer than the largest batch, no more than all batches together (= when no overlap).
VERIFY_SQL = """
SELECT CASE WHEN
    EXISTS (SELECT 1 FROM dbo.etl_batch_audit WHERE load_run_id = '{{ run_id }}')
    AND (SELECT COUNT(*) FROM dbo.transactions WHERE load_run_id = '{{ run_id }}')
        BETWEEN (SELECT COALESCE(MAX(rows_valid), 0) FROM dbo.etl_batch_audit WHERE load_run_id = '{{ run_id }}')
            AND (SELECT COALESCE(SUM(rows_valid), 0) FROM dbo.etl_batch_audit WHERE load_run_id = '{{ run_id }}')
THEN 1 ELSE 0 END
"""


with DAG(
    dag_id="tidal_poc_scenario2_lift_and_shift",
    description="Tidal 1:1 replacement - scripts stay on the edge node, Airflow orchestrates",
    schedule=CFG["schedule"],
    start_date=pendulum.datetime(2026, 11, 1, tz=CFG["timezone"]),
    catchup=False,
    max_active_runs=1,  # Tidal-style: never overlap runs of the same job group
    user_defined_filters={"ps_encode": ps_encode},
    default_args={
        "owner": "tidal-poc",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
        "on_failure_callback": notify_failure,
    },
    tags=["tidal-poc", "scenario-2", "lift-and-shift"],
) as dag:

    win_to_win_move = windows_task(
        "win_to_win_move", WIN_TO_WIN_PS, smb_move,
        {"src": CFG["smb_source_dir"], "dst": CFG["smb_staging_dir"], "pattern": CFG["file_pattern"]},
    )

    win_to_edge = SSHOperator(
        task_id="win_to_edge",
        ssh_conn_id=CFG["edge_ssh_conn_id"],
        command=EDGE + f"bash {CFG['edge_scripts_dir']}/win_to_edge.sh {BATCH_ID}",
        cmd_timeout=1800,
    )

    manifest = PythonOperator(task_id="build_cleanup_manifest", python_callable=build_cleanup_manifest)

    win_cleanup = windows_task("win_cleanup", WIN_CLEANUP_PS, smb_cleanup, {"staging": CFG["smb_staging_dir"]})

    edge_to_hdfs = SSHOperator(
        task_id="edge_to_hdfs",
        ssh_conn_id=CFG["edge_ssh_conn_id"],
        command=EDGE + f"bash {CFG['edge_scripts_dir']}/load_to_hdfs.sh {BATCH_ID}",
        cmd_timeout=1800,
    )

    choose_engine = BranchPythonOperator(task_id="choose_step5_engine", python_callable=choose_step5_engine)

    step5_edge_python = SSHOperator(
        task_id="step5_edge_python",
        ssh_conn_id=CFG["edge_ssh_conn_id"],
        command=EDGE + f"python3 {CFG['edge_scripts_dir']}/etl_to_mssql.py "
                       f"--input-dir \"$EDGE_INBOUND_DIR/{BATCH_ID}\" --batch-id {BATCH_ID} "
                       "--load-run-id '{{ run_id }}'",
        cmd_timeout=3600,
    )

    # VERIFY: 'overrides' is Jinja-templated in the CDEJobRunOperator shipped with the customer's CDE version.
    step5_cde_spark = CDEJobRunOperator(
        task_id="step5_cde_spark",
        job_name=CFG["spark_job_name"],
        overrides={"spark": {"args": spark_args(BATCH_ID)}},
    )

    verify_load = SQLCheckOperator(
        task_id="verify_load",
        conn_id=CFG["mssql_conn_id"],
        sql=VERIFY_SQL,
        trigger_rule="none_failed_min_one_success",  # one step-5 branch is always skipped
    )

    edge_housekeeping = SSHOperator(
        task_id="edge_housekeeping",
        ssh_conn_id=CFG["edge_ssh_conn_id"],
        command=EDGE + f"bash {CFG['edge_scripts_dir']}/housekeeping.sh {BATCH_ID}",
        trigger_rule="none_failed",
    )

    (win_to_win_move >> win_to_edge >> manifest >> win_cleanup >> edge_to_hdfs >> choose_engine
     >> [step5_edge_python, step5_cde_spark] >> verify_load >> edge_housekeeping)
