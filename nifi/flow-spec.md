# NiFi flow spec — Scenario 1 ingest (replaces Tidal steps 1–4)

Target: Cloudera Flow Management (CFM) on the PVC Base cluster, or Cloudera DataFlow on Private Cloud. Processor names below are from NiFi 1.2x/2.x. **Verify the processor list on the customer's NiFi version:** `ListSmb`/`FetchSmb` and the FetchSmb *Completion Strategy* only exist in recent releases. On older versions, use `GetSmbFile` with *Keep Source File = false*.

Output contract (the Spark job depends on this):

```
/data/tidal_poc/landing/<batch_id>/*.csv
/data/tidal_poc/landing/<batch_id>/_MANIFEST   <- one file name per line, written LAST
```

## Parameter context `tidal-poc`

| Parameter | Example | Notes |
|---|---|---|
| `smb.hostname` | `TBD-WIN-HOST` | TBD-WIN-CONN |
| `smb.share` | `feeds` | |
| `smb.domain` / `smb.username` / `smb.password` (sensitive) | | Service account. Kerberos is possible with an SMB client service (verify) |
| `smb.source.dir` | `inbound` | where the CSVs arrive today |
| `smb.processed.dir` | `processed` | used if Completion Strategy = Move |
| `hdfs.landing.dir` | `/data/tidal_poc/landing` | |
| `kerberos.principal` / keytab | `svc_tidal@EXAMPLE.COM` | Kerberos User Service (KeytabUserService) |
| `cde.airflow.api.url` | `https://<vc-host>/...` | TBD, see the trigger section below |
| `cde.workload.user` / `cde.workload.password` (sensitive) | | used to get a CDE access token |

## Flow

```
[SmbjClientProviderService]                       (controller service: host, share, credentials)
        │
1  ListSmb               dir=#{smb.source.dir}, file filter=.*\.csv, min file age=60 sec   (skip files still being written)
        │                 listing strategy=Tracking Timestamps (state kept in NiFi; no duplicate pickup)
2  FetchSmb              completion strategy=Move File -> #{smb.processed.dir}   (or Delete File)   == Tidal step 3
        │
3  UpdateAttribute       batch_id = ${now():toNumber():divide(900000):multiply(900000):format('yyyyMMdd_HHmm')}
        │                 (15-minute batch windows; or derive the batch id from the file name if one exists)
   ├──► (optional) PutSmbFile   to a second share/folder, only if a downstream Windows consumer still needs   == Tidal step 1
   │                            the copy that Tidal makes today. Otherwise step 1 goes away.
4  PutHDFS               directory=#{hdfs.landing.dir}/${batch_id}, conflict=replace, Kerberos User Service   == Tidal step 4
        │ success
5  ReplaceText           replacement value=${filename}   (FlowFile content becomes its file name)
6  MergeContent          correlation attribute=batch_id, merge strategy=Bin-Packing, delimiter=newline,
        │                 max bin age=5 min (closes the batch), min entries=1
7  UpdateAttribute       filename=_MANIFEST
8  PutHDFS               directory=#{hdfs.landing.dir}/${batch_id}     -> batch is now "ready" for Spark
        │ success
9  InvokeHTTP            get CDE access token (Knox token endpoint, basic auth with the workload user)   VERIFY
10 EvaluateJsonPath      access_token -> attribute
11 InvokeHTTP            POST trigger for tidal_poc_scenario1_modernized with conf {"batch_id": "${batch_id}"}   TBD
```

Failure relationships on 1, 2, 4, 8 and 11 go to a retry loop (`RetryFlowFile`, 3 attempts), then to a `PutEmail`/`PublishKafka` alert. This gives you the same alerting Tidal provides. NiFi provenance records every file from the share through to HDFS, which covers the audit trail Tidal job logs provide today.

## Triggering Airflow from NiFi (step 11)

The Spark job processes **every** batch that has a `_MANIFEST` by default, so the trigger works even without conf. Passing `batch_id` is only an optimization.

| Option | Call | Status |
|---|---|---|
| A. Airflow stable REST API exposed by the CDE VC | `POST <airflow-api>/api/v1/dags/tidal_poc_scenario1_modernized/dagRuns` body `{"conf":{"batch_id":"..."}}`, header `Authorization: Bearer <token>` | VERIFY the endpoint path on the customer's CDE version |
| B. CDE Jobs API | `POST <jobs-api-url>/jobs/tidal-poc-scenario1-modernized/run` | VERIFY whether DAG conf can be passed |
| C. No push: polling | set `scenario1_schedule` (for example `*/15 * * * *`) in `tidal_poc_config` and drop steps 9–11 | always works; adds up to one interval of latency |

Start with C to unblock the POC, then switch to A or B once the endpoint is confirmed.
