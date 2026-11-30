# 04 — Scenario 2: lift & shift

Airflow on CDE replaces Tidal job for job. The python scripts stay on the edge node, and Airflow reaches them over SSH. It reaches the Windows server via WinRM, SSH or SMB, whichever the customer confirms (**TBD-WIN-CONN**).

```mermaid
flowchart LR
  subgraph CDE[CDE Private Cloud VC]
    AF[Airflow DAG<br/>tidal_poc_scenario2_lift_and_shift]
    SP[CDE Spark job<br/>optional step 5]
  end
  subgraph WIN[Windows server]
    IN[(inbound)] --> ST[(staging)]
  end
  subgraph EDGE[Edge node]
    SC[existing scripts]
    LD[(local inbound/&lt;batch&gt;)]
  end
  HDFS[(HDFS landing)]
  SQL[(SQL Server)]

  AF -- "1 WinRM/SSH/SMB: robocopy /MOV" --> WIN
  AF -- "2 SSH: win_to_edge.sh" --> SC
  ST -- "smbclient / scp pull" --> LD
  AF -- "3 WinRM/SSH/SMB: delete listed files" --> ST
  AF -- "4 SSH: load_to_hdfs.sh" --> SC
  LD --> HDFS
  AF -- "5a SSH: etl_to_mssql.py" --> SC
  SC --> SQL
  AF -. "5b CDEJobRunOperator" .-> SP
  HDFS -.-> SP -.-> SQL
  AF -- verify_load --> SQL
```

## Task-by-task

| Task | Operator | Command / logic | Notes |
|---|---|---|---|
| `win_to_win_move` | `WinRMOperator` \| `SSHOperator` \| `PythonOperator`+`SambaHook` | `robocopy <src> <staging> *.csv /MOV /R:3 /W:10`. Exit codes 0–7 count as success | Transport chosen by `windows_transport`. The SSH variant sends PowerShell as `-EncodedCommand`, so no quoting problems |
| `win_to_edge` | `SSHOperator` → edge node | `win_to_edge.sh <batch_id>` pulls with `smbclient` or `scp` | The edge node pulls, so files never pass through the Airflow worker pod. stdout is the list of transferred files |
| `build_cleanup_manifest` | `PythonOperator` | Decodes that stdout from XCom. Skips the rest of the run if no files arrived | Cleanup can only delete what was actually transferred |
| `win_cleanup` | same transport as step 1 | `Remove-Item -LiteralPath` for each listed file | Tidal parity for step 3 |
| `edge_to_hdfs` | `SSHOperator` | `load_to_hdfs.sh`: `kinit -kt`, then `hdfs dfs -put`, then `_MANIFEST` last | Same batch contract as Scenario 1 |
| `choose_step5_engine` | `BranchPythonOperator` | Reads `step5_engine` **at run time** | Flip to Spark without redeploying the DAG |
| `step5_edge_python` | `SSHOperator` | `etl_to_mssql.py` (today's script; a stand-in is in this repo) | Must write the audit row |
| `step5_cde_spark` | `CDEJobRunOperator` | Same Spark job as Scenario 1, with `--batch-id {{ ts_nodash }}` | Incremental modernization |
| `verify_load` | `SQLCheckOperator` (`mssql` conn) | Audit row exists, and the target row count is consistent with it | `none_failed_min_one_success`, because one branch is always skipped |
| `edge_housekeeping` | `SSHOperator` | `housekeeping.sh`: removes the local batch and archives the HDFS landing dir if still there | Idempotent |

DAG-level settings: `max_active_runs=1` (no overlapping runs, as with a Tidal job group), 2 retries with a 5-minute delay, a 1-hour execution timeout, `on_failure_callback` for alerts, and `catchup=False`.

## Replacing the stand-in scripts with the customer's real ones

The repo's `edge_node/scripts/*` define the **interface**. The customer's scripts can be wrapped rather than rewritten:

1. Each script takes `<batch_id>` and reads the rest from `/opt/tidal_poc/conf/edge.env`.
2. It exits non-zero on failure. Airflow retries and alerts on that.
3. `win_to_edge` prints the transferred file names on stdout.
4. Step 5 inserts one row into `dbo.etl_batch_audit`. If the real script can't, change `verify_load` to a check it can satisfy, such as a row count by load date.

## Trade-offs vs Scenario 1

| | Scenario 2 | Scenario 1 |
|---|---|---|
| Time to first run | fastest: reuse the scripts | needs the NiFi flow and the Spark job |
| Moving parts | Airflow + Windows remoting + edge node + scripts | NiFi + Spark, with Airflow kept thin |
| Data hops | Windows → edge disk → HDFS | Windows → HDFS |
| Scalability of step 5 | single node (unless `cde_spark`) | Spark on Kubernetes |
| Credentials | Windows creds in Airflow connections and/or on the edge node | Windows creds in a NiFi parameter context only |
