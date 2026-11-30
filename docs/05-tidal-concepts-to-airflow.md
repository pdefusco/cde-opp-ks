# 05 — Tidal concepts → Airflow on CDE

Use this as a checklist when inventorying the customer's Tidal jobs. Ask for a Tidal job export.

| Tidal concept | Airflow on CDE equivalent | In this repo |
|---|---|---|
| Job group | DAG (or a `TaskGroup` inside a DAG) | one DAG per scenario |
| Job | Task (operator instance) | `win_to_edge`, `edge_to_hdfs`, … |
| Job dependency (job A completes OK → job B) | `a >> b`. The default `trigger_rule=all_success` | linear chain mirroring steps 1–5 |
| Dependency on "completed with any status" / on failure | `trigger_rule="all_done"` / `"one_failed"` | `edge_housekeeping` uses `none_failed` |
| Cross-group dependency | `ExternalTaskSensor`, or Airflow **Datasets** (data-aware scheduling) | — |
| Calendar / schedule | `schedule=` cron or timedelta. Custom **Timetable** for business calendars (holidays, fiscal periods) | `schedule` in `tidal_poc_config` |
| Time zone of the Tidal master | `start_date=pendulum.datetime(..., tz=...)` (DST-aware) | `timezone` in `tidal_poc_config` |
| File event / file trigger | NiFi → API trigger (event-driven), or a sensor (`SFTPSensor`, `FileSensor`, `WebHDFSSensor`) in `reschedule` mode | Scenario 1 NiFi trigger |
| Agent (Windows / Unix) | **Connection** (WinRM / SSH / Samba). No agent to install | `win_winrm`, `win_ssh`, `win_smb`, `edge_node_ssh` |
| Runtime user / credentials | Connection credentials (encrypted in the Airflow DB), CDE workload credentials for Spark | `mssql-poc` CDE credential |
| Job variables / parameters | Airflow **Variables**, DAG **params**, Jinja macros (`{{ ds }}`, `{{ ts_nodash }}`, `{{ run_id }}`) | `tidal_poc_config` Variable, `batch_id` param |
| Output passed between jobs | **XCom** | step 2 file list → step 3 cleanup |
| Exit-code based success | Operators fail on non-zero exit codes. Custom mapping goes in the script (see robocopy 0–7) | `WIN_TO_WIN_PS` |
| Rerun / restart from failure | "Clear" a task in the UI; downstream re-runs. `retries` / `retry_delay` for automatic retries | `retries=2` |
| Concurrency limits / resources | `max_active_runs`, `max_active_tasks`, **pools** | `max_active_runs=1` |
| Timeouts / late alerts | `execution_timeout`, SLAs / `sla_miss_callback` (Airflow 2) | `execution_timeout=1h` |
| Alerts / notifications | `on_failure_callback`, email, Slack/MS Teams providers, ServiceNow | `notify_failure()` |
| Job history / output | Airflow UI (grid, Gantt, logs), CDE job runs UI, Spark UI | — |
| Hold / disable a job | Pause the DAG; mark a task skipped/success | — |

## Migration approach for the wider Tidal estate (after the POC)

1. **Export** Tidal job definitions (XML/CSV) and **classify** them: file movement (→ NiFi), compute/ETL (→ Spark), script execution (→ SSHOperator), SQL (→ SQL operators).
2. **Generate** DAG skeletons from the export with a small converter that templates dependencies, schedules and connections. The DAGs here are the target pattern.
3. **Run in parallel**: Tidal stays the system of record while Airflow runs in shadow mode against non-prod targets. Compare row counts using the audit table.
4. **Cut over** job group by job group. Retire Tidal agents once their last job group has moved.
