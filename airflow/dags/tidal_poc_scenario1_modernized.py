"""
Scenario 1 - modernized: NiFi does the file movement, CDE Spark does the ETL, Airflow orchestrates.

    Tidal step                               Owner in this design
    1 Windows -> Windows CSV move            NiFi  (PutSmbFile, only if a Windows-side copy is still needed)
    2 Windows -> edge node                   eliminated: NiFi ListSmb/FetchSmb reads the share directly
    3 Windows cleanup                        NiFi  (FetchSmb completion strategy = Move/Delete)
    4 edge node -> HDFS                      NiFi  (PutHDFS -> <landing>/<batch_id>/ + _MANIFEST)
    5 validate/transform -> SQL Server       this DAG: step5_cde_spark -> verify_load

Triggering (see docs/03-scenario1-modernized.md):
  * event-driven (default, schedule=None): NiFi calls the Airflow/CDE API after writing _MANIFEST,
    optionally passing {"batch_id": "..."} as DAG run conf.
  * polling fallback: set "schedule" in the Variable; the Spark job then picks up every ready batch.
"""
from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

log = logging.getLogger(__name__)

DEFAULTS = {
    "mssql_conn_id": "mssql_poc",
    "spark_job_name": "tidal-poc-step5-spark",
    "spark_landing_path": "/data/tidal_poc/landing",
    "spark_archive_path": "/data/tidal_poc/archive",
    "spark_quarantine_path": "/data/tidal_poc/quarantine",
    "spark_schema_file": "/app/mount/sample_schema.json",
    "spark_jdbc_url": "jdbc:sqlserver://TBD-MSSQL-HOST:1433;databaseName=poc;encrypt=true;trustServerCertificate=true",
    "spark_secret_dir": "/etc/dex/secrets/mssql-poc",  # VERIFY: CDE workload-credential mount path
    "scenario1_schedule": None,  # None = triggered by NiFi; e.g. "*/15 * * * *" for the polling fallback
    "timezone": "UTC",
}


def load_config() -> dict:
    try:
        override = Variable.get("tidal_poc_config", default_var={}, deserialize_json=True)
    except Exception:  # metadata DB unreachable at parse time (CI, local lint)
        override = {}
    return {**DEFAULTS, **override}


CFG = load_config()


def notify_failure(context):
    """Tidal alert parity. Swap for email / MS Teams / ServiceNow provider as required."""
    ti = context["task_instance"]
    log.error("TIDAL-POC FAILURE dag=%s task=%s run=%s try=%s log=%s",
              ti.dag_id, ti.task_id, context["run_id"], ti.try_number, ti.log_url)


# Target rows stamped with this run id are the union of the batches' valid keys: no fewer than the largest
# batch, no more than all batches together (= when no overlap). An empty polling run passes with 0 = 0.
VERIFY_SQL = """
SELECT CASE WHEN
    (SELECT COUNT(*) FROM dbo.transactions WHERE load_run_id = '{{ run_id }}')
        BETWEEN (SELECT COALESCE(MAX(rows_valid), 0) FROM dbo.etl_batch_audit WHERE load_run_id = '{{ run_id }}')
            AND (SELECT COALESCE(SUM(rows_valid), 0) FROM dbo.etl_batch_audit WHERE load_run_id = '{{ run_id }}')
THEN 1 ELSE 0 END
"""


with DAG(
    dag_id="tidal_poc_scenario1_modernized",
    description="NiFi ingests from Windows SMB into HDFS; CDE Spark validates, transforms and loads SQL Server",
    schedule=CFG["scenario1_schedule"],
    start_date=pendulum.datetime(2026, 11, 1, tz=CFG["timezone"]),
    catchup=False,
    max_active_runs=1,
    params={
        # Empty = process every batch under the landing path that has a _MANIFEST.
        "batch_id": Param("", type="string", description="Single NiFi batch to process (optional)"),
    },
    default_args={
        "owner": "tidal-poc",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
        "on_failure_callback": notify_failure,
    },
    tags=["tidal-poc", "scenario-1", "modernized"],
) as dag:

    # VERIFY: 'overrides' is Jinja-templated in the CDEJobRunOperator shipped with the customer's CDE version.
    step5_cde_spark = CDEJobRunOperator(
        task_id="step5_cde_spark",
        job_name=CFG["spark_job_name"],
        overrides={"spark": {"args": [
            "--landing-path", CFG["spark_landing_path"],
            "--archive-path", CFG["spark_archive_path"],
            "--quarantine-path", CFG["spark_quarantine_path"],
            "--schema-file", CFG["spark_schema_file"],
            "--jdbc-url", CFG["spark_jdbc_url"],
            "--secret-dir", CFG["spark_secret_dir"],
            "--batch-id", "{{ params.batch_id }}",
            "--load-run-id", "{{ run_id }}",
        ]}},
    )

    verify_load = SQLCheckOperator(task_id="verify_load", conn_id=CFG["mssql_conn_id"], sql=VERIFY_SQL)

    step5_cde_spark >> verify_load
