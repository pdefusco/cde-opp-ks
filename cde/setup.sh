#!/usr/bin/env bash
# Deploy the POC into a CDE Private Cloud virtual cluster with the cde CLI.
# Prereqs: cde CLI configured for the VC (~/.cde/config.yaml: vcluster-endpoint, user, tls-insecure as needed),
#          mssql-jdbc jar downloaded to ./jars/ (see docs/07-cde-deployment.md).
# Every command marked VERIFY: check flags with `cde <cmd> --help` on the customer's CDE version first.
set -euo pipefail
cd "$(dirname "$0")/.."

SPARK_RES=tidal-poc-spark
DAG_RES=tidal-poc-dags
AIRFLOW_ENV=tidal-poc-airflow-env
CRED=mssql-poc
SPARK_JOB=tidal-poc-step5-spark
MSSQL_JAR=${MSSQL_JAR:-jars/mssql-jdbc-12.8.1.jre11.jar}

# ---------------------------------------------------------------- Spark job (step 5)
cde resource create --name "$SPARK_RES" --type files || true
cde resource upload --name "$SPARK_RES" \
  --local-path spark/csv_validate_transform_to_mssql.py \
  --local-path spark/schemas/sample_schema.json \
  --local-path "$MSSQL_JAR"

# SQL Server credentials as a CDE workload credential, mounted into the driver/executors.   VERIFY
cde credential create --name "$CRED" --type basic --username "${MSSQL_USER:?set MSSQL_USER}" || true

# Default args only; both DAGs pass the full arg list through 'overrides' at run time.        VERIFY --jars / --workload-credential
cde job create --name "$SPARK_JOB" --type spark \
  --mount-1-resource "$SPARK_RES" \
  --application-file csv_validate_transform_to_mssql.py \
  --jars "$(basename "$MSSQL_JAR")" \
  --workload-credential "$CRED" \
  --executor-cores 2 --executor-memory 4g --num-executors 2 \
  --arg --landing-path --arg /data/tidal_poc/landing \
  --arg --archive-path --arg /data/tidal_poc/archive \
  --arg --quarantine-path --arg /data/tidal_poc/quarantine \
  --arg --schema-file --arg /app/mount/sample_schema.json \
  --arg --load-run-id --arg manual \
  --arg --dry-run \
  || cde job update --name "$SPARK_JOB" --mount-1-resource "$SPARK_RES"

# ---------------------------------------------------------------- Airflow python env (3rd-party providers)   VERIFY
cde resource create --name "$AIRFLOW_ENV" --type airflow-python-env || true
cde resource upload --name "$AIRFLOW_ENV" --local-path airflow/requirements.txt
echo "Wait for the env build to finish (cde resource describe --name $AIRFLOW_ENV), then activate it:"
echo "  cde airflow activate-pyenv --pyenv-resource-name $AIRFLOW_ENV    # VERIFY command name"

# ---------------------------------------------------------------- Airflow DAGs
cde resource create --name "$DAG_RES" --type files || true
cde resource upload --name "$DAG_RES" \
  --local-path airflow/dags/tidal_poc_scenario1_modernized.py \
  --local-path airflow/dags/tidal_poc_scenario2_lift_and_shift.py

for dag in tidal_poc_scenario1_modernized tidal_poc_scenario2_lift_and_shift; do
  cde job create --name "${dag//_/-}" --type airflow --mount-1-resource "$DAG_RES" --dag-file "${dag}.py" \
    || cde job update --name "${dag//_/-}" --mount-1-resource "$DAG_RES" --dag-file "${dag}.py"
done

cat <<'EOF'

Next (Airflow UI of the VC -> Admin):
  Connections: edge_node_ssh (SSH), mssql_poc (Microsoft SQL Server),
               win_winrm (WinRM) | win_ssh (SSH) | win_smb (Samba)    <- whichever transport is confirmed (TBD-WIN-CONN)
  Variable:    tidal_poc_config = JSON overrides, see docs/07-cde-deployment.md
Smoke test the Spark job alone (dry run, default args):  cde job run --name tidal-poc-step5-spark --wait
EOF
