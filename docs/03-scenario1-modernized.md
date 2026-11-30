# 03 — Scenario 1: modernized (preferred)

NiFi moves the files, Spark on CDE does the ETL, and Airflow on CDE orchestrates and verifies. The edge node drops out of the data path.

```mermaid
flowchart LR
  subgraph WIN[Windows server]
    SH[(SMB share<br/>inbound)]
  end
  subgraph BASE[PVC Base cluster]
    NIFI[NiFi / CFM<br/>ListSmb → FetchSmb → PutHDFS]
    HDFS[(HDFS<br/>landing/&lt;batch&gt;/ + _MANIFEST)]
    ARCH[(archive / quarantine)]
  end
  subgraph CDE[CDE Private Cloud VC]
    AF[Airflow DAG<br/>tidal_poc_scenario1_modernized]
    SP[Spark job<br/>csv_validate_transform_to_mssql]
  end
  SQL[(SQL Server)]

  SH -- "pull + move/delete (steps 1-3)" --> NIFI
  NIFI -- "step 4" --> HDFS
  NIFI -- "API trigger (batch ready)" --> AF
  AF -- CDEJobRunOperator --> SP
  HDFS --> SP
  SP -- "rejects / processed batch" --> ARCH
  SP -- "JDBC: staging + MERGE + audit (step 5)" --> SQL
  AF -- "SQLCheckOperator verify_load" --> SQL
```

## Components

| Piece | File | What it does |
|---|---|---|
| NiFi flow | [`nifi/flow-spec.md`](../nifi/flow-spec.md) | Lists the share, fetches each CSV, then moves or deletes the source. Writes to `landing/<batch_id>/`, closes the batch with `_MANIFEST`, and triggers Airflow |
| Airflow DAG | [`airflow/dags/tidal_poc_scenario1_modernized.py`](../airflow/dags/tidal_poc_scenario1_modernized.py) | `step5_cde_spark` → `verify_load`. Two tasks, because the platform does the rest |
| Spark job | [`spark/csv_validate_transform_to_mssql.py`](../spark/csv_validate_transform_to_mssql.py) | Validates, quarantines bad rows, transforms, then staging + `MERGE` + audit with an in-transaction reconcile, then archives |
| Rules | [`spark/schemas/sample_schema.json`](../spark/schemas/sample_schema.json) | Columns, types, not-null, regex, allowed values, ranges, business key |
| Target DDL | [`sql/ddl.sql`](../sql/ddl.sql) | Target, staging and audit tables |

## Data-quality behaviour

- **Malformed rows** (wrong column count) and **rule failures** go to `quarantine/<run_id>/<batch_id>/` as Parquet. Each row keeps its raw values plus a `reject_reason` such as `amount:bad_decimal(18,2)`, `currency:not_allowed`, `duplicate_key` or `malformed_row;...`.
- **Reject threshold** (`--max-reject-pct`, default 20%): above it, the batch fails *before* anything is loaded. The batch stays in landing for investigation, and Airflow marks the task failed and alerts.
- **Idempotent load**: valid rows are written to the staging table, then `MERGE`d on the business key. Re-delivered or re-run batches update the target instead of duplicating it.
- **Reconciliation**, at two levels:
  1. Inside the job's transaction, rows in the target stamped with this batch and run must equal `rows_valid`. Otherwise the batch rolls back.
  2. Airflow's `verify_load` checks the run as a whole: target rows stamped with this run's id must fall between the largest batch's `rows_valid` and the sum across batches.

## Triggering options

| Option | How | When to use |
|---|---|---|
| **Event-driven** (default, `schedule=None`) | NiFi calls the Airflow or CDE API after `_MANIFEST`. See the trigger section in `nifi/flow-spec.md` | Target state. Lowest latency, and replaces Tidal file-event triggers |
| **Polling** | Set `scenario1_schedule` (for example `*/15 * * * *`) in `tidal_poc_config` | Unblocks the POC before the API endpoint/token flow is confirmed. The job processes whatever batches are ready |
| **Airflow-driven pull** | Airflow starts the NiFi process group over the NiFi REST API (HttpOperator), then waits | Only if the customer wants Airflow to own every start time |

Because a batch is defined by `_MANIFEST`, all three options use the same Spark job unchanged.

## Optional extensions (beyond the POC)

- Land curated data as **Iceberg** tables as well as SQL Server, so data is queryable in CDW/Impala, with time travel and schema evolution.
- Write quarantine to an Iceberg table and build a DQ dashboard on it.
- Use Ozone instead of HDFS for landing if the customer is moving to it. Only the path scheme changes (`ofs://`).
