# 07 — Deploying to CDE Private Cloud

`cde/setup.sh` scripts all of this. Run each command once by hand first on the customer's CDE version. Lines marked VERIFY depend on the release.

## 1. Prerequisites

- A CDE service and virtual cluster on PVC, with the `cde` CLI configured (`~/.cde/config.yaml` with `vcluster-endpoint`, `user`, and `tls-insecure: true` if the PVC certificates are self-signed).
- The SQL Server JDBC driver for the VC's Java version, for example:
  `curl -L -o jars/mssql-jdbc-12.8.1.jre11.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.8.1.jre11/mssql-jdbc-12.8.1.jre11.jar`
  (use the `jre8` build on Java 8 runtimes).
- HDFS dirs: `/data/tidal_poc/{landing,archive,quarantine}`, writable by the CDE workload user (Spark), the NiFi service user and the edge-node principal.
- SQL Server objects from `sql/ddl.sql`.

## 2. Airflow python environment (3rd-party providers)

CDE lets you add OSS Airflow providers through a python-env resource built from `airflow/requirements.txt`:

```bash
cde resource create --name tidal-poc-airflow-env --type airflow-python-env      # VERIFY
cde resource upload --name tidal-poc-airflow-env --local-path airflow/requirements.txt
cde resource describe --name tidal-poc-airflow-env                              # wait for status=ready
cde airflow activate-pyenv --pyenv-resource-name tidal-poc-airflow-env          # VERIFY command name
```

Pin versions with the Airflow constraints file for the VC's Airflow version. This is the most common cause of build failures. Ask the customer whether the Airflow pods can reach PyPI or need an internal mirror (`pip.conf` / index URL in the env resource).

## 3. Spark job

```bash
cde resource create --name tidal-poc-spark --type files
cde resource upload --name tidal-poc-spark \
  --local-path spark/csv_validate_transform_to_mssql.py \
  --local-path spark/schemas/sample_schema.json \
  --local-path jars/mssql-jdbc-12.8.1.jre11.jar
cde credential create --name mssql-poc --type basic --username <sql_login>      # VERIFY, prompts for password
cde job create --name tidal-poc-step5-spark --type spark --mount-1-resource tidal-poc-spark \
  --application-file csv_validate_transform_to_mssql.py --jars mssql-jdbc-12.8.1.jre11.jar \
  --workload-credential mssql-poc ...                                           # see cde/setup.sh
cde job run --name tidal-poc-step5-spark --wait                                 # dry-run smoke test
```

Resources are mounted at `/app/mount/`, which is why the DAGs default to `--schema-file /app/mount/sample_schema.json`.

## 4. Airflow jobs

```bash
cde resource create --name tidal-poc-dags --type files
cde resource upload --name tidal-poc-dags --local-path airflow/dags/tidal_poc_scenario1_modernized.py \
                                          --local-path airflow/dags/tidal_poc_scenario2_lift_and_shift.py
cde job create --name tidal-poc-scenario1-modernized   --type airflow --mount-1-resource tidal-poc-dags --dag-file tidal_poc_scenario1_modernized.py
cde job create --name tidal-poc-scenario2-lift-and-shift --type airflow --mount-1-resource tidal-poc-dags --dag-file tidal_poc_scenario2_lift_and_shift.py
```

Each DAG is a single self-contained file. Shared helpers are deliberately avoided so each one deploys as a single `--dag-file`.

## 5. Connections and the config Variable (Airflow UI → Admin)

| Conn id | Type | Used by |
|---|---|---|
| `edge_node_ssh` | SSH (host, user, private key in *Extra* `{"private_key": "..."}`) | Scenario 2 |
| `win_winrm` / `win_ssh` / `win_smb` | WinRM / SSH / Samba. **Only the confirmed one (TBD-WIN-CONN)** | Scenario 2 |
| `mssql_poc` | Microsoft SQL Server (host, 1433, schema=`poc`, login) | `verify_load` |
| `cde_runtime_api` | created by CDE. `CDEJobRunOperator` uses it by default | step 5 Spark |

Variable `tidal_poc_config` (JSON). Only keys that differ from the DAG `DEFAULTS` are needed:

```json
{
  "windows_transport": "winrm",
  "win_source_dir": "D:\\feeds\\inbound",
  "win_staging_dir": "D:\\feeds\\staging",
  "step5_engine": "edge_python",
  "spark_jdbc_url": "jdbc:sqlserver://sqlprod01:1433;databaseName=poc;encrypt=true;trustServerCertificate=true",
  "schedule": "0 1 * * *",
  "scenario1_schedule": null,
  "timezone": "America/New_York"
}
```

`windows_transport`, `schedule` and `timezone` are read when the DAG file is parsed; changes take effect on the next parse. `step5_engine` is read at run time.

## 6. Edge node (Scenario 2)

```bash
sudo mkdir -p /opt/tidal_poc/{scripts,conf} /data/tidal_poc/inbound
sudo cp edge_node/scripts/* /opt/tidal_poc/scripts/
sudo cp edge_node/conf/edge.env.example /opt/tidal_poc/conf/edge.env && sudo chmod 600 /opt/tidal_poc/conf/edge.env
# + smbclient (samba-client), krb5-workstation, python3 + pyodbc + msodbcsql18 for the stand-in step-5 script
```
