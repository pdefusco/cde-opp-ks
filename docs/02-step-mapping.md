# 02 — Step-by-step mapping

The core table of the POC: what each Tidal step becomes in each scenario.

| # | Tidal step | Scenario 2: lift & shift (Airflow replaces Tidal only) | Scenario 1: modernized (preferred) |
|---|---|---|---|
| 1 | Windows → Windows move | `win_to_win_move`: **WinRMOperator** running `robocopy /MOV` (or SSHOperator to Windows OpenSSH, or SambaHook move). TBD-WIN-CONN | **NiFi** `PutSmbFile`, only if a Windows-side copy is still needed. Usually the step goes away: NiFi reads the source folder directly |
| 2 | Windows → edge node | `win_to_edge`: **SSHOperator** on the edge node runs `win_to_edge.sh`, which pulls with `smbclient` or `scp`. Data never passes through the Airflow worker | **Eliminated.** NiFi `ListSmb` → `FetchSmb` reads the share; no edge node |
| 3 | Windows cleanup | `build_cleanup_manifest` → `win_cleanup`: deletes **exactly** the files step 2 reported, using WinRM `Remove-Item` / SambaHook `remove` | **NiFi** `FetchSmb` *Completion Strategy* = Move/Delete, done atomically per file |
| 4 | Edge node → HDFS | `edge_to_hdfs`: SSHOperator runs `load_to_hdfs.sh` (`kinit` + `hdfs dfs -put` + `_MANIFEST`) | **NiFi** `PutHDFS` (Kerberos) + `_MANIFEST` via `MergeContent` |
| 5 | Validate/transform → SQL Server | `choose_step5_engine` branch: `step5_edge_python` (SSHOperator, today's script) **or** `step5_cde_spark` (CDEJobRunOperator) | **CDE Spark** job `csv_validate_transform_to_mssql.py`, run by `CDEJobRunOperator` |
| + | *(new)* Load verification | `verify_load`: SQLCheckOperator compares target rows with the audit table | same |
| + | *(new)* Housekeeping | `edge_housekeeping`: removes local copies and archives the HDFS landing dir | Spark archives the batch; NiFi state tracks what was listed |
| + | Trigger | Cron schedule (replaces the Tidal calendar) | **Event-driven**: NiFi calls the Airflow/CDE API when a batch is ready. Polling fallback available |

## Why Spark for step 5 (in both scenarios)

| | Python on the edge node | Spark on CDE |
|---|---|---|
| Scale | one process, one node | executors autoscale on the CDE PVC cluster |
| Isolation | competes with edge-node users | Kubernetes pods with per-job resources and quotas |
| Data quality | log lines | rejected rows kept as Parquet with a `reject_reason` per rule, plus counts in the audit table |
| Idempotency | depends on the script | staging table + `MERGE` on the business key, so re-runs are safe |
| Observability | Tidal job log | CDE job UI, Spark UI, logs, and history per run |
| Change cost | rewrite the script | rules live in `sample_schema.json`; change the JSON, not the code |

Scenario 2 can flip step 5 to Spark through a single config key (`step5_engine=cde_spark`) without touching steps 1–4. That makes it the natural on-ramp from Scenario 2 to Scenario 1.

## What moves into which product

```mermaid
flowchart TB
  subgraph S2[Scenario 2]
    direction LR
    a1[Airflow: WinRM/SMB/SSH task] --> a2[Airflow SSH → edge script] --> a3[Airflow WinRM/SMB cleanup] --> a4[Airflow SSH → hdfs put] --> a5{step5_engine}
    a5 -->|edge_python| a6[SSH → python script]
    a5 -->|cde_spark| a7[CDE Spark]
  end
  subgraph S1[Scenario 1]
    direction LR
    n1[NiFi ListSmb/FetchSmb] --> n2[NiFi PutHDFS + _MANIFEST] -->|API trigger| f1[Airflow] --> f2[CDE Spark] --> f3[SQL Server]
  end
```
