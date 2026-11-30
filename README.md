# cde-opp-ks — Tidal → Cloudera Data Engineering (CDE) Airflow POC

This POC replaces **Tidal** orchestration of edge-node python scripts on a CDP PVC Base cluster with **CDE Airflow on CDP Private Cloud**. It covers two scenarios:

| | **Scenario 1 — Modernize** (preferred) | **Scenario 2 — Lift & shift** |
|---|---|---|
| Idea | Use the right engine per step: NiFi for file movement, Spark for ETL, Airflow to orchestrate | Keep the scripts and swap Tidal for Airflow |
| Steps 1–4 (Windows moves → edge → cleanup → HDFS) | NiFi `ListSmb`/`FetchSmb`/`PutHDFS`. **Edge node bypassed** | Airflow WinRM/SSH/SMB + SSH-to-edge-node tasks |
| Step 5 (validate/transform → SQL Server) | CDE Spark job | Existing python on the edge node, **or** CDE Spark (one config flag) |
| DAG | [`tidal_poc_scenario1_modernized.py`](airflow/dags/tidal_poc_scenario1_modernized.py), 2 tasks | [`tidal_poc_scenario2_lift_and_shift.py`](airflow/dags/tidal_poc_scenario2_lift_and_shift.py), 1:1 with Tidal |

> **Windows connectivity is not confirmed yet.** The customer is verifying how Tidal reaches the Windows server. Everything that depends on it is marked **`TBD-WIN-CONN`**. The Windows transport is a config switch (`winrm` | `ssh` | `smb`), so nothing needs to be rewritten once the answer comes in. See [docs/06](docs/06-connectivity-security.md).

## Docs

1. [Current state (Tidal)](docs/01-current-state.md): the five steps, pain points and assumptions
2. [**Step-by-step mapping**](docs/02-step-mapping.md): each Tidal step → Scenario 2 operator → Scenario 1 component, and why Spark for step 5
3. [Scenario 1: modernized](docs/03-scenario1-modernized.md): architecture, data-quality behaviour, trigger options
4. [Scenario 2: lift & shift](docs/04-scenario2-lift-and-shift.md): task-by-task, how to plug in the real scripts
5. [Tidal concepts → Airflow](docs/05-tidal-concepts-to-airflow.md): job groups, calendars, file events, agents, alerts; estate migration approach
6. [Connectivity, security, TBD register](docs/06-connectivity-security.md)
7. [Deploying to CDE Private Cloud](docs/07-cde-deployment.md)

## Repo layout

```
airflow/dags/            both DAGs (self-contained, single-file CDE Airflow jobs)
airflow/requirements.txt OSS providers for the CDE Airflow python env (ssh, winrm, samba, mssql, ...)
spark/                   step-5 PySpark job + JSON validation rules
nifi/flow-spec.md        Scenario 1 NiFi flow, processor by processor
edge_node/               Scenario 2 edge-node scripts (stand-ins for the customer's) + env template
sql/ddl.sql              target, staging and audit tables
sample_data/             synthetic CSV generator with deliberate bad rows
cde/setup.sh             cde CLI deployment
tests/                   DAG integrity tests
```
