# 06 — Connectivity, security and open items

CDE on Private Cloud runs Airflow and Spark as **pods** on the ECS/OpenShift cluster. Every network path below starts from that pod network, **not** from the Base cluster nodes. Firewall requests must name the ECS/OCP worker node egress IPs or NAT range.

## Network paths

| From → To | Port | Protocol | Needed for | Scenario |
|---|---|---|---|---|
| CDE Airflow pods → Windows server | 5985 / 5986 | WinRM HTTP/HTTPS | steps 1 & 3 (`windows_transport=winrm`) | 2 — **TBD-WIN-CONN** |
| CDE Airflow pods → Windows server | 22 | SSH (Windows OpenSSH) | steps 1 & 3 (`windows_transport=ssh`) | 2 — **TBD-WIN-CONN** |
| CDE Airflow pods → Windows server | 445 | SMB 2/3 | steps 1 & 3 (`windows_transport=smb`) | 2 — **TBD-WIN-CONN** |
| Edge node → Windows server | 445 or 22 | SMB / SCP | step 2 pull | 2 — **TBD-WIN-CONN** |
| CDE Airflow pods → edge node | 22 | SSH | steps 2, 4, 5a, housekeeping | 2 |
| NiFi nodes → Windows server | 445 | SMB 2/3 | ListSmb / FetchSmb / PutSmbFile | 1 — **TBD-WIN-CONN** |
| NiFi nodes → HDFS | 8020 / 9866 | HDFS RPC / DataNode | PutHDFS | 1 |
| NiFi nodes → CDE VC API | 443 | HTTPS | trigger DAG | 1 |
| CDE Spark pods → HDFS (Base) | 8020 / 9866 | HDFS RPC / DataNode | read landing, write quarantine/archive | 1, 2 (5b) |
| CDE Spark pods → SQL Server | 1433 | TDS (JDBC) | step 5 load | 1, 2 (5b) |
| CDE Airflow pods → SQL Server | 1433 | TDS | `verify_load` | 1, 2 |
| Edge node → SQL Server | 1433 | TDS (ODBC) | step 5a | 2 |

Verifying connectivity from inside CDE before the POC: run a throwaway Airflow DAG with an `SSHOperator`/`WinRMOperator` "hello" task, or a Spark job that opens a socket to `host:port`. Testing from a laptop or an edge node proves nothing about the pod network.

## Credentials

| Credential | Stored in | Notes |
|---|---|---|
| Windows service account | Airflow connection `win_winrm` / `win_ssh` / `win_smb` (encrypted). NiFi parameter context (sensitive). `smb.auth` on the edge node | WinRM auth: NTLM is simplest; Kerberos needs a krb5 config in the Airflow image (verify). Prefer HTTPS/5986 |
| Edge-node SSH | Airflow connection `edge_node_ssh` (private key) | Dedicated service account with a restricted `authorized_keys`. Can be limited to `/opt/tidal_poc/scripts` |
| Kerberos keytab for HDFS (scenario 2) | Edge node, `chmod 600` | Same principal Tidal uses today, or a new service principal |
| SQL Server login (Spark) | **CDE workload credential** `mssql-poc`, mounted into the job | VERIFY the mount path on the customer's CDE version (`spark_secret_dir`) |
| SQL Server login (Airflow `verify_load`) | Airflow connection `mssql_poc` | A read-only login is enough |
| CDE API token (NiFi trigger) | NiFi parameter context (sensitive) | Short-lived Knox token per call. Workload user scoped to the VC |

## Open items (TBD register)

| ID | Item | Owner | Blocks |
|---|---|---|---|
| **TBD-WIN-CONN** | Which of WinRM / OpenSSH / SMB is allowed to the Windows server, from where (CDE pods, edge node, NiFi), and with which account. Customer is verifying Tidal→Windows connectivity | Customer infra | Scenario 2 steps 1–3, Scenario 1 NiFi source |
| TBD-FW | Firewall rules from the CDE pod network to the Windows server, edge node and SQL Server | Customer network | Both |
| TBD-NIFI | CFM on Base vs CDF on PVC; NiFi version (does it have ListSmb/FetchSmb + completion strategy?) | Customer platform | Scenario 1 |
| TBD-SCHEMA | Real CSV layouts, validation rules, transformations, target tables | Customer data team | Spark job config |
| TBD-MSSQL | SQL Server version, auth mode, upsert vs append, staging permissions (`CREATE`/`TRUNCATE`) | Customer DBA | Step 5 |
| TBD-VOLUME | Files/day, sizes, SLA, Tidal calendars | Customer | Sizing, schedule |
| VERIFY-CDE | CDE version: Airflow version, `airflow-python-env` CLI flow, `CDEJobRunOperator` templated fields, workload credential mount path, API endpoint for triggering a DAG with conf | Cloudera SE | Deployment |
