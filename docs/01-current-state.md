# 01 — Current state (Tidal)

```mermaid
flowchart LR
  subgraph WIN[Windows server]
    A[(inbound folder)] -- "1 move CSVs" --> B[(staging folder)]
  end
  subgraph EDGE[PVC Base edge node]
    C[python scripts]
    D[(local dir)]
  end
  B -- "2 transfer" --> D
  B -. "3 cleanup" .-> X((deleted))
  D -- "4 hdfs put" --> H[(HDFS)]
  D -- "5 validate + transform (python)" --> S[(SQL Server)]
  T{{Tidal master + agents}} -.orchestrates 1-5.-> WIN
  T -.-> EDGE
```

| # | Step | Runs where | Driven by |
|---|---|---|---|
| 1 | Move CSVs between folders/servers on Windows | Windows server | Tidal job (Windows agent) |
| 2 | Send files to the edge node | Windows → edge node | Tidal job |
| 3 | Clean up the Windows files | Windows server | Tidal job |
| 4 | Load files from the edge node into HDFS | Edge node | Tidal job → python/`hdfs dfs` |
| 5 | Validate and transform (ETL), then write to SQL Server | Edge node (single python process) | Tidal job → python |

## Pain points this POC addresses

- **Single-node ETL.** Step 5 runs on one edge node. It doesn't scale with volume, and it competes with interactive edge-node users.
- **Data copied twice.** Files go Windows → edge local disk → HDFS. The edge node is a pass-through hop.
- **Orchestration outside the platform.** Tidal is a separate product with its own licence, agents and alerting, and it has no view of Spark or HDFS.
- **Limited data-quality visibility.** Rejected rows and row counts live in script logs.

## Assumptions (to confirm with the customer)

| ID | Assumption | Status |
|---|---|---|
| TBD-WIN-CONN | How Windows is reached (SMB share, WinRM, OpenSSH, Tidal agent only) and which account | **Open.** Customer is verifying Tidal→Windows connectivity today |
| TBD-SCHEMA | CSV layouts, validation rules, transformations, target tables | Open. The repo uses a placeholder `transactions` dataset |
| TBD-VOLUME | Files per run, file sizes, schedule/SLA, Tidal calendars and dependencies | Open |
| TBD-MSSQL | SQL Server version, auth (SQL login vs AD/Kerberos), load pattern (append vs upsert) | Open. The repo uses SQL login with MERGE |
| TBD-NIFI | Is CFM/NiFi licensed and deployed on the Base cluster, or CDF on PVC? | Open. Needed for Scenario 1 |
